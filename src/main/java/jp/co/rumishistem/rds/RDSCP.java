package jp.co.rumishistem.rds;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import jp.co.rumishistem.rds.Type.CompressType;
import jp.rumi_room.rntp_java.RNTP;
import jp.rumi_room.rntp_java.Type.RNTPMessage;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.SQL;
import su.rumishistem.rumi_java_sql.SQLC;
import su.rumishistem.rumi_java_sql.SQLValue;
import su.rumishistem.rsdf_java.RSDFEncoder;

/**
 * RDSCP（RDS Controle Protocol）サーバー。規格はDBのrdscp.md参照。
 * RNTP（UDP、既定9502番）の上に載せ、RNTPメッセージ1つ＝RDSCPフレーム1つとする。
 * 認証は無い（LAN内専用）。非公開リンクも取得できる。
 *
 * 基本構文: [RDSCP][0x00][トランザクションID(u32)][コマンド(u8)][引数長さ(u32)][引数]
 * 応答:     [トランザクションID(u32)][ステータス(u8)][本文長(u32)][本文]
 * 数値は全てビッグエンディアン。
 *
 * UPLOADのデータ本体は、応答と同じ形のデータフレームで流す（規格未定部分の実装判断）:
 * [トランザクションID(u32)][0x11][本文長(u32)][オフセット(u64)][データ]
 * オフセットは受け取ったバイト数と一致しなければ失敗（0x40）にする。
 * RNTPメッセージ同士の到着順は保証されないため、クライアントは1チャンクごとに
 * RNTPの送信成功（既読）を待ってから次を送ること。GETDATAのチャンク送信も
 * 同じ理由でサーバー側が既読を待ってから次を送る。
 */
public class RDSCP {
	private final static int CHUNK_SIZE = 1024 * 1024;
	//アップロードセッションの無操作タイムアウト（ミリ秒）。超えたら取り消す
	private final static long UPLOAD_TIMEOUT_MS = 10 * 60 * 1000L;
	//GETDATAチャンクの既読待ちタイムアウト（ミリ秒）
	private final static long SEND_ACK_TIMEOUT_MS = 120 * 1000L;

	private static RNTP node;
	//既読待ちで長時間塞がる処理があるため上限を付ける
	private final static ExecutorService executor = Executors.newFixedThreadPool(32);
	//送信成功（既読）待ち: RNTPメッセージID -> ラッチ
	private final static ConcurrentHashMap<Long, AckWaiter> ack_map = new ConcurrentHashMap<>();
	//待ち受け登録前に届いた送信結果: RNTPメッセージID -> 成功か
	private final static ConcurrentHashMap<Long, Boolean> ack_done_map = new ConcurrentHashMap<>();
	//アップロード中セッション: 送信元アドレス + トランザクションID -> セッション
	private final static ConcurrentHashMap<String, UploadSession> upload_map = new ConcurrentHashMap<>();

	private static class AckWaiter {
		final CountDownLatch latch = new CountDownLatch(1);
		volatile boolean success;
	}

	private static class UploadSession {
		UUID filer_id;
		long size;
		long received;
		long last_activity_ms;
	}

	private static class LinkInfo {
		long link_id;
		Path path;
		CompressType compress = CompressType.None;
		//配信形式でのサイズ。未処理リンク（tmp）は-1で実ファイルサイズを使う
		long size = -1;
		String mimetype = "unknown";
	}

	public static void start() {
		start(new RNTP(Config.Rdscp.Port));
	}

	//テスト用にRNTPノードを差し替えて開始する
	public static void start(RNTP test_node) {
		try {
			node = test_node;
			//GETDATAの1024KiBチャンク＋ヘッダーが収まるよう上限を広げる
			node.set_max_message_size(4L * 1024 * 1024);
			node.set_message_listener(new RNTP.MessageListener() {
				@Override
				public void on_message(final RNTPMessage message) {
					//RNTPのイベントループを塞がないよう別スレッドで処理する
					try {
						executor.execute(new Runnable() {
						@Override
						public void run() {
							handle_message(message);
						}
						});
					} catch (java.util.concurrent.RejectedExecutionException ex) {
						Main.logger.print(SeverityLevel.Error, "[ RDSCP ] 処理スレッドが不足しています");
					}
				}
			});
			node.set_send_listener(new RNTP.SendListener() {
				@Override
				public void on_send_success(long message_id) {
					AckWaiter waiter = ack_map.remove(message_id);
					if (waiter != null) {
						waiter.success = true;
						waiter.latch.countDown();
					} else {
						ack_done_map.put(message_id, Boolean.TRUE);
					}
				}

				@Override
				public void on_send_failure(long message_id) {
					AckWaiter waiter = ack_map.remove(message_id);
					if (waiter != null) {
						waiter.latch.countDown();
					} else {
						ack_done_map.put(message_id, Boolean.FALSE);
					}
				}
			});
			node.start();
			start_upload_sweeper();
			Main.logger.print(SeverityLevel.Ok, "[ RDSCP ] UDP " + Config.Rdscp.Port + " で待ち受け開始");
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ RDSCP ] 起動に失敗しました");
		}
	}

	private static void handle_message(RNTPMessage message) {
		byte[] data = message.get_data();
		InetSocketAddress from = message.get_from();
		long response_tid = -1;
		try {
			//データフレーム（UPLOADの本体）: [tid][0x11][本文長][オフセット(u64)][データ]
			if (data.length >= 9 && (data[4] & 0xFF) == 0x11) {
				handle_upload_data(from, data);
				return;
			}

			//コマンドフレーム: [RDSCP][0x00][tid][コマンド][引数長さ][引数]
			if (data.length < 15) return;
			if (data[0] != 'R' || data[1] != 'D' || data[2] != 'S' || data[3] != 'C' || data[4] != 'P') return;
			if (data[5] != 0x00) return;
			long tid = get_u32(data, 6);
			response_tid = tid;
			int command = data[10] & 0xFF;
			long arg_length = get_u32(data, 11);
			if (arg_length != data.length - 15) {
				send_response(from, tid, 0x40, null);
				return;
			}
			byte[] arg = new byte[(int)arg_length];
			System.arraycopy(data, 15, arg, 0, arg.length);

			switch (command) {
				case 0x00: {
					send_response(from, tid, 0x20, null);
					break;
				}
				case 0x01: {
					handle_upload(from, tid, arg);
					break;
				}
				case 0x02: {
					handle_delete(from, tid, arg);
					break;
				}
				case 0x03: {
					handle_getmeta(from, tid, arg);
					break;
				}
				case 0x04: {
					handle_getdata(from, tid, arg);
					break;
				}
				default: {
					send_response(from, tid, 0x40, null);
					break;
				}
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ RDSCP ] 処理に失敗しました: " + ex.getMessage());
			//クライアントをタイムアウトまで待たせない
			if (response_tid >= 0) {
				try {
					send_response(from, response_tid, 0x40, null);
				} catch (Exception ignored) {
				}
			}
		}
	}

	//0x01 UPLOAD。引数はRSDF（BUCKET / NAME / SIZE / PUBLIC）。同名上書き不可。PUBLICが真なら公開で登録する(省略時は非公開)
	private static void handle_upload(InetSocketAddress from, long tid, byte[] arg) throws Exception {
		LinkedHashMap<String, Object> dict = decode_arg(arg);
		String bucket = arg_string(dict, "BUCKET");
		String name = arg_string(dict, "NAME");
		Long size = arg_long(dict, "SIZE");
		boolean is_public = arg_boolean(dict, "PUBLIC");
		if (valid_bucket_name(bucket, name) == false || size == null || size.longValue() < 0) {
			send_response(from, tid, 0x40, null);
			return;
		}

		//同名が既にあれば上書き不可（削除待ちも含む。ユニークキーで弾かれるため先に見る）
		if (link_exists(bucket, name)) {
			send_response(from, tid, 0x40, null);
			return;
		}
		//バケットは事前登録必須（Filerの自動登録をRDSCP経由で素通りさせない）
		if (bucket_exists(bucket) == false) {
			send_response(from, tid, 0x40, null);
			return;
		}
		//tmp置き場の空き容量を超えるアップロードは受け付けない
		if (size.longValue() > Files.getFileStore(Config.Dir.Tmp).getUsableSpace()) {
			send_response(from, tid, 0x40, null);
			return;
		}
		//同じ送信元・tidのセッションが進行中なら重複として弾く
		if (upload_map.containsKey(upload_key(from, tid))) {
			send_response(from, tid, 0x40, null);
			return;
		}

		UploadSession session = new UploadSession();
		session.filer_id = Filer.upload_prepare(bucket, name, is_public);
		session.size = size.longValue();
		session.received = 0;
		session.last_activity_ms = System.currentTimeMillis();
		if (upload_map.putIfAbsent(upload_key(from, tid), session) != null) {
			Filer.upload_cancel(session.filer_id);
			send_response(from, tid, 0x40, null);
			return;
		}

		send_response(from, tid, 0x10, null);

		//0バイトはデータ本体が無いのでそのまま完了させる
		if (session.size == 0) {
			finish_upload(from, tid, session);
		}
	}

	private static void handle_upload_data(InetSocketAddress from, byte[] data) throws Exception {
		long tid = get_u32(data, 0);
		long body_length = get_u32(data, 5);
		if (body_length != data.length - 9 || body_length < 8) {
			send_response(from, tid, 0x40, null);
			return;
		}
		long offset = get_u64(data, 9);
		int data_length = (int)body_length - 8;

		UploadSession session = upload_map.get(upload_key(from, tid));
		if (session == null) {
			send_response(from, tid, 0x40, null);
			return;
		}

		synchronized (session) {
			//順序がずれたチャンクは受け付けない（クライアントは既読を待って直列に送る前提）
			if (offset != session.received || session.received + data_length > session.size) {
				upload_map.remove(upload_key(from, tid));
				Filer.upload_cancel(session.filer_id);
				send_response(from, tid, 0x40, null);
				return;
			}
			byte[] chunk = new byte[data_length];
			System.arraycopy(data, 17, chunk, 0, data_length);
			Filer.upload_add(session.filer_id, chunk);
			session.received += data_length;
			session.last_activity_ms = System.currentTimeMillis();

			if (session.received == session.size) {
				finish_upload(from, tid, session);
			}
		}
	}

	private static void finish_upload(InetSocketAddress from, long tid, UploadSession session) {
		upload_map.remove(upload_key(from, tid));
		try {
			Filer.upload_end(session.filer_id);
			send_response(from, tid, 0x20, null);
		} catch (Exception ex) {
			ex.printStackTrace();
			Filer.upload_cancel(session.filer_id);
			send_response(from, tid, 0x40, null);
		}
	}

	//0x02 DELETE。引数はRSDF（BUCKET / NAME）
	private static void handle_delete(InetSocketAddress from, long tid, byte[] arg) throws Exception {
		LinkedHashMap<String, Object> dict = decode_arg(arg);
		String bucket = arg_string(dict, "BUCKET");
		String name = arg_string(dict, "NAME");
		if (valid_bucket_name(bucket, name) == false) {
			send_response(from, tid, 0x40, null);
			return;
		}
		try {
			//削除済み・不存在は失敗にする（Filer.deleteは削除済みでも通ってしまうため先に見る）
			if (find_link(bucket, name) == null) {
				send_response(from, tid, 0x40, null);
				return;
			}
			Filer.delete(bucket, name);
			send_response(from, tid, 0x20, null);
		} catch (FileNotFoundException ex) {
			send_response(from, tid, 0x40, null);
		}
	}

	//0x03 GETMETA。引数はRSDF（BUCKET / NAME）。非公開関係なし
	private static void handle_getmeta(InetSocketAddress from, long tid, byte[] arg) throws Exception {
		LinkedHashMap<String, Object> dict = decode_arg(arg);
		String bucket = arg_string(dict, "BUCKET");
		String name = arg_string(dict, "NAME");
		if (valid_bucket_name(bucket, name) == false) {
			send_response(from, tid, 0x40, null);
			return;
		}
		LinkInfo info = find_link(bucket, name);
		if (info == null) {
			send_response(from, tid, 0x40, null);
			return;
		}
		long size = info.size;
		if (size < 0) size = Files.size(info.path);

		LinkedHashMap<String, Object> body = new LinkedHashMap<>();
		body.put("ID", info.link_id);
		body.put("BUCKET", bucket);
		body.put("NAME", name);
		body.put("MIMETYPE", info.mimetype);
		body.put("SIZE", size);
		send_response(from, tid, 0x20, RSDFEncoder.encode(body));
	}

	//0x04 GETDATA。引数はRSDF（BUCKET / NAME / RANGE_START / RANGE_END）。
	//RANGE_START・RANGE_ENDは任意で、配信形式に対する開始位置と終了位置（両端含む）。
	//最初の0x21の本文はこれから送るバイト数（u64）。Range無しならファイルサイズと一致する。
	//その後に1024KiBずつ0x21で本文を送り、全部送ったら特に何もしない
	private static void handle_getdata(InetSocketAddress from, long tid, byte[] arg) throws Exception {
		LinkedHashMap<String, Object> dict = decode_arg(arg);
		String bucket = arg_string(dict, "BUCKET");
		String name = arg_string(dict, "NAME");
		if (valid_bucket_name(bucket, name) == false) {
			send_response(from, tid, 0x40, null);
			return;
		}

		//実体が圧縮確定等で消えていたらDBを読み直して1回だけ再試行する（GetServerと同じ）
		for (int attempt = 0; attempt < 2; attempt++) {
			LinkInfo info = find_link(bucket, name);
			if (info == null) {
				send_response(from, tid, 0x40, null);
				return;
			}
			try {
				send_data(from, tid, info, dict);
				return;
			} catch (FileNotFoundException ex) {
				if (attempt == 1) {
					Main.logger.print(SeverityLevel.Error, "[ RDSCP ] リンクの実体がありません: " + ex.getMessage());
					send_response(from, tid, 0x40, null);
					return;
				}
			}
		}
	}

	private static void send_data(InetSocketAddress from, long tid, LinkInfo info, LinkedHashMap<String, Object> dict) throws Exception {
		//JPEG XL・AVIF実体は配信形式へ展開したキャッシュから送る（GetServerと同じ）
		Path served_path = info.path;
		CompressType served_type = info.compress;
		long total = info.size;
		if (info.compress == CompressType.JpegXl || info.compress == CompressType.Avif || info.compress == CompressType.AvifLossless) {
			served_path = Compress.decode_cached(info.path, info.compress, info.mimetype);
			served_type = CompressType.None;
			total = Files.size(served_path);
		}
		if (total < 0) total = Files.size(served_path);
		if (Files.exists(served_path) == false) throw new FileNotFoundException(served_path.toString());

		long start = 0;
		long end = total - 1;
		Long range_start = arg_long(dict, "RANGE_START");
		Long range_end = arg_long(dict, "RANGE_END");
		if (range_start != null) start = range_start.longValue();
		if (range_end != null) end = range_end.longValue();
		if (start < 0 || start > total || end < start - 1) {
			send_response(from, tid, 0x40, null);
			return;
		}
		if (end > total - 1) end = total - 1;
		long length = 0;
		if (total > 0 && end >= start) length = end - start + 1;

		//実体は先に開く（圧縮確定で素が消えても開いたまま読み続けられる）
		try (InputStream in = Compress.open_input(served_path, served_type)) {
			//実体が短い場合はヘッダーを送る前に失敗させる
			in.skipNBytes(start);
			//最初の0x21: これから送るバイト数
			byte[] size_body = new byte[8];
			put_u64(size_body, 0, length);
			if (send_response_wait_ack(from, tid, 0x21, size_body) == false) return;

			byte[] buffer = new byte[CHUNK_SIZE];
			long remain = length;
			while (remain > 0) {
				int read = in.read(buffer, 0, (int)Math.min(buffer.length, remain));
				if (read <= 0) {
					//告知したバイト数に満たないまま終わる場合は失敗を明示する
					send_response(from, tid, 0x40, null);
					return;
				}
				byte[] chunk = new byte[read];
				System.arraycopy(buffer, 0, chunk, 0, read);
				//RNTPメッセージ同士の到着順は保証されないので、既読を待ってから次を送る
				if (send_response_wait_ack(from, tid, 0x21, chunk) == false) return;
				remain -= read;
			}
		}
	}

	//リンクを探す。削除済み・不存在はnull。公開フラグは見ない
	private static LinkInfo find_link(String bucket, String name) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` AS LINK_ID, l.`FILE` AS FILE_ID, l.`IS_PROCESSED` AS PROCESSED, "
				+ "f.`MIMETYPE` AS MIMETYPE, f.`COMPRESS` AS COMPRESS, f.`SIZE` AS SIZE, m.`CONTENT_TYPE` AS CONTENT_TYPE "
				+ "FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` LEFT JOIN `DATA_FILE` f ON f.`ID` = l.`FILE` LEFT JOIN `DATA_LINK_METADATA` m ON m.`LINK_ID` = l.`ID` "
				+ "WHERE b.`NAME` = ? AND l.`NAME` = ? AND l.`IS_DELETED` = 0;",
				new Object[] { bucket, name }
			);
			if (select.length == 0) return null;
			Map<String, SQLValue> row = select[0];

			LinkInfo info = new LinkInfo();
			info.link_id = long_value(row.get("LINK_ID"));
			//判定済みMIMETYPEを優先する。unknown・空文字ならリンク側の申告へ、それも無ければunknown
			if (row.get("CONTENT_TYPE").is_null() == false && MimeType.is_unknown(row.get("CONTENT_TYPE").as_string()) == false) info.mimetype = row.get("CONTENT_TYPE").as_string();
			if (row.get("MIMETYPE").is_null() == false && MimeType.is_unknown(row.get("MIMETYPE").as_string()) == false) info.mimetype = row.get("MIMETYPE").as_string();

			if (row.get("FILE_ID").is_null() == false && bool_value(row.get("PROCESSED"))) {
				if (row.get("COMPRESS").is_null() == false) info.compress = CompressType.from_value((int)long_value(row.get("COMPRESS")));
				info.path = Compress.entity_path(long_value(row.get("FILE_ID")), info.compress);
				if (row.get("SIZE").is_null() == false) info.size = long_value(row.get("SIZE"));
			} else {
				//未処理リンクはtmp実体をそのまま返す
				info.path = Config.Dir.Tmp.resolve(String.valueOf(info.link_id));
			}
			return info;
		} finally {
			sql.close();
		}
	}

	private static boolean link_exists(String bucket, String name) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? AND l.`NAME` = ?;",
				new Object[] { bucket, name }
			);
			return select.length > 0;
		} finally {
			sql.close();
		}
	}

	private static boolean bucket_exists(String bucket) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT `NAME` FROM `DATA_BUCKET` WHERE `NAME` = ?;",
				new Object[] { bucket }
			);
			return select.length > 0;
		} finally {
			sql.close();
		}
	}

	private static boolean valid_bucket_name(String bucket, String name) {
		if (bucket == null || name == null) return false;
		if (bucket.length() == 0 || bucket.length() > 63) return false;
		if (name.length() == 0 || name.length() > 256) return false;
		return true;
	}

	//放置されたアップロードセッションを取り消す
	private static void start_upload_sweeper() {
		Thread sweeper = new Thread(new Runnable() {
			@Override
			public void run() {
				while (true) {
					try {
						Thread.sleep(60 * 1000L);
					} catch (InterruptedException ex) {
						return;
					}
					long now = System.currentTimeMillis();
					for (Map.Entry<String, UploadSession> entry : upload_map.entrySet()) {
						UploadSession session = entry.getValue();
						//データ処理中なら待ってから、活動時刻を再確認する
						synchronized (session) {
							if (now - session.last_activity_ms > UPLOAD_TIMEOUT_MS) {
								if (upload_map.remove(entry.getKey(), session)) {
									Filer.upload_cancel(session.filer_id);
									Main.logger.print(SeverityLevel.Error, "[ RDSCP ] アップロードがタイムアウトしたので取り消しました");
								}
							}
						}
					}
					//取りこぼし防止用キャッシュが際限なく増えないよう掃除する
					if (ack_done_map.size() > 10000) ack_done_map.clear();
				}
			}
		});
		sweeper.setDaemon(true);
		sweeper.start();
	}

	private static String upload_key(InetSocketAddress from, long tid) {
		return from.toString() + "/" + tid;
	}

	private static LinkedHashMap<String, Object> decode_arg(byte[] arg) {
		try {
			LinkedHashMap<String, Object> dict = su.rumishistem.rsdf_java.RSDFDecoder.decode(arg).get_dict();
			if (dict == null) return new LinkedHashMap<>();
			return dict;
		} catch (Exception ex) {
			return new LinkedHashMap<>();
		}
	}

	private static String arg_string(LinkedHashMap<String, Object> dict, String key) {
		Object value = dict.get(key);
		if (value instanceof String) return (String)value;
		return null;
	}

	private static boolean arg_boolean(LinkedHashMap<String, Object> dict, String key) {
		Object value = dict.get(key);
		if (value instanceof Boolean) return ((Boolean)value).booleanValue();
		if (value instanceof Number) return ((Number)value).longValue() != 0;
		return false;
	}

	private static Long arg_long(LinkedHashMap<String, Object> dict, String key) {
		Object value = dict.get(key);
		if (value instanceof Number) return Long.valueOf(((Number)value).longValue());
		return null;
	}

	//応答を送る。既読は待たない
	private static void send_response(InetSocketAddress from, long tid, int status, byte[] body) {
		node.send(from, build_response(tid, status, body));
	}

	//応答を送ってRNTPの既読を待つ。失敗・タイムアウトでfalse
	private static boolean send_response_wait_ack(InetSocketAddress from, long tid, int status, byte[] body) throws InterruptedException {
		long message_id = node.send(from, build_response(tid, status, body));
		AckWaiter waiter = new AckWaiter();
		ack_map.put(message_id, waiter);
		//登録前に送信結果が届いていたらそれを使う
		Boolean done = ack_done_map.remove(message_id);
		if (done != null) {
			ack_map.remove(message_id);
			return done.booleanValue();
		}
		boolean acked = waiter.latch.await(SEND_ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
		ack_map.remove(message_id);
		ack_done_map.remove(message_id);
		return acked && waiter.success;
	}

	private static byte[] build_response(long tid, int status, byte[] body) {
		int body_length = 0;
		if (body != null) body_length = body.length;
		ByteBuffer buffer = ByteBuffer.allocate(9 + body_length).order(ByteOrder.BIG_ENDIAN);
		buffer.putInt((int)tid);
		buffer.put((byte)status);
		buffer.putInt(body_length);
		if (body != null) buffer.put(body);
		return buffer.array();
	}

	private static long get_u32(byte[] data, int offset) {
		return ((long)(data[offset] & 0xFF) << 24)
			| ((long)(data[offset + 1] & 0xFF) << 16)
			| ((long)(data[offset + 2] & 0xFF) << 8)
			| (data[offset + 3] & 0xFF);
	}

	private static long get_u64(byte[] data, int offset) {
		long value = 0;
		for (int i = 0; i < 8; i++) {
			value = (value << 8) | (data[offset + i] & 0xFFL);
		}
		return value;
	}

	private static void put_u64(byte[] data, int offset, long value) {
		for (int i = 7; i >= 0; i--) {
			data[offset + i] = (byte)value;
			value >>>= 8;
		}
	}

	//DBの列型でInteger/Long/Boolean等が変わるので、型に依存しない読み方をする
	private static long long_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Number) return ((Number)object).longValue();
		if (object instanceof Boolean) {
			if (((Boolean)object).booleanValue()) return 1;
			return 0;
		}
		return Long.parseLong(String.valueOf(object));
	}

	private static boolean bool_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Boolean) return ((Boolean)object).booleanValue();
		if (object instanceof Number) return ((Number)object).longValue() != 0;
		return String.valueOf(object).equals("true") || String.valueOf(object).equals("1");
	}
}
