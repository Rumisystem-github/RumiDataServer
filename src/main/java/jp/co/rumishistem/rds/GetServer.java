package jp.co.rumishistem.rds;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import jp.co.rumishistem.rds.S3.S3Auth;
import jp.co.rumishistem.rds.Type.CompressType;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.SQL;
import su.rumishistem.rumi_java_sql.SQLC;
import su.rumishistem.rumi_java_sql.SQLValue;

/**
 * 公開配信サーバー。
 * http://host:port/バケット名/リンク名 で、IS_PUBLICなリンクだけを配信する。
 * IS_DELETEDなもの、IS_PUBLICではないもの、存在しないものは全て404（存在を漏らさない）。
 * アップロード直後の大量アクセスで帯域が死ぬ対策として、
 * 長期キャッシュ（immutable）・ETag/304・Range・同時接続数制限を持つ。
 * 同一ファイルへの配信は最大5クライアント（設定可）ずつに絞り、
 * 1ブロックずつ順番に送るローテーションで公平に回す。溢れた分は待ち行列へ。
 */
public class GetServer {
	private static Semaphore connection_semaphore = new Semaphore(0);
	private final static ConcurrentHashMap<String, AtomicInteger> ip_connection_map = new ConcurrentHashMap<>();

	private static class LinkInfo {
		Path path;
		CompressType compress = CompressType.None;
		//解凍後のサイズ。未処理リンク（tmp）は-1で実ファイルサイズを使う
		long size = -1;
		String mimetype;
		String cache_control;
		String content_disposition;
		String content_encoding;
		String etag;
	}

	//同一ファイル配信のローテーション制御
	private final static ConcurrentHashMap<String, FileScheduler> file_scheduler_map = new ConcurrentHashMap<>();

	private static class FileScheduler {
		final ArrayList<ClientSlot> active_list = new ArrayList<>();
		final ArrayList<ClientSlot> waiting_list = new ArrayList<>();
		ClientSlot current;
		//現在の番の期限。これを過ぎたら待ち側が番を奪える（遅い・止まった相手対策）
		long turn_deadline;
	}

	private static class ClientSlot {
		final String file_key;
		final FileScheduler scheduler;
		//期限切れで番を奪われた＝書き込みで止まっている。書き終わるまで番を回さない
		//（回すと周回ごとに期限待ちが発生して全体が遅くなるため）
		boolean stalled;

		ClientSlot(String file_key, FileScheduler scheduler) {
			this.file_key = file_key;
			this.scheduler = scheduler;
		}
	}

	//配信枠を取る。待ち行列が溢れたらnull、待ち時間切れでもnull
	private static ClientSlot acquire_slot(String file_key) throws InterruptedException {
		FileScheduler scheduler = file_scheduler_map.computeIfAbsent(file_key, key -> new FileScheduler());
		ClientSlot slot = new ClientSlot(file_key, scheduler);
		synchronized (scheduler) {
			if (scheduler.active_list.size() < Config.Get.MaxClientPerFile && scheduler.waiting_list.isEmpty()) {
				scheduler.active_list.add(slot);
				if (scheduler.current == null) {
					scheduler.current = slot;
					scheduler.turn_deadline = System.currentTimeMillis() + Config.Get.TurnTimeoutSec * 1000L;
				}
				return slot;
			}
			if (scheduler.waiting_list.size() >= Config.Get.MaxQueuePerFile) {
				return null;
			}
			scheduler.waiting_list.add(slot);
			long deadline = System.currentTimeMillis() + Config.Get.QueueTimeoutSec * 1000L;
			while (scheduler.active_list.contains(slot) == false) {
				long remain = deadline - System.currentTimeMillis();
				if (remain <= 0) {
					scheduler.waiting_list.remove(slot);
					return null;
				}
				scheduler.wait(remain);
			}
			return slot;
		}
	}

	//自分の番が来るまで待つ。番の持ち主が期限内に1ブロック送り終えなければ番を奪う。
	//奪われた側は書き込みが終わってもそのまま次ブロックで番を取り直すだけで、切断はしない。
	//奪われた側は書き終わるまで番を回されないので、期限待ちは止まったブロックごとに1回だけ
	private static void wait_turn(ClientSlot slot) throws InterruptedException {
		FileScheduler scheduler = slot.scheduler;
		synchronized (scheduler) {
			while (scheduler.active_list.size() > 1 && scheduler.current != slot) {
				//番の持ち主が居なくなっていたら番を回す
				if (scheduler.active_list.contains(scheduler.current) == false) {
					scheduler.current = next_slot(scheduler, slot);
					scheduler.turn_deadline = System.currentTimeMillis() + Config.Get.TurnTimeoutSec * 1000L;
					scheduler.notifyAll();
					continue;
				}
				long remain = scheduler.turn_deadline - System.currentTimeMillis();
				if (remain <= 0) {
					//期限切れ。遅い・止まった相手を待たずに番を奪う
					scheduler.current.stalled = true;
					scheduler.current = slot;
					scheduler.turn_deadline = System.currentTimeMillis() + Config.Get.TurnTimeoutSec * 1000L;
					scheduler.notifyAll();
					break;
				}
				scheduler.wait(Math.min(remain, 1000));
			}
		}
	}

	//slotの次に番を回す相手。止まっている相手は飛ばす。全員止まっていたらslot自身
	private static ClientSlot next_slot(FileScheduler scheduler, ClientSlot slot) {
		int index = scheduler.active_list.indexOf(slot);
		for (int i = 1; i <= scheduler.active_list.size(); i++) {
			ClientSlot candidate = scheduler.active_list.get((index + i) % scheduler.active_list.size());
			if (candidate.stalled == false) return candidate;
		}
		return slot;
	}

	//1ブロック送り終わったら次のクライアントへ番を渡す
	private static void pass_turn(ClientSlot slot) {
		FileScheduler scheduler = slot.scheduler;
		synchronized (scheduler) {
			//書き込みで止まっていた分が終わったので、また番を回してよい
			slot.stalled = false;
			//番を奪われた後なら、今の持ち主の番を上書きしない
			if (scheduler.current == slot && scheduler.active_list.size() > 1) {
				scheduler.current = next_slot(scheduler, slot);
				scheduler.turn_deadline = System.currentTimeMillis() + Config.Get.TurnTimeoutSec * 1000L;
			}
			scheduler.notifyAll();
		}
	}

	//配信枠を返す。待ち行列の先頭を繰り上げる
	private static void release_slot(ClientSlot slot) {
		FileScheduler scheduler = slot.scheduler;
		synchronized (scheduler) {
			scheduler.active_list.remove(slot);
			scheduler.waiting_list.remove(slot);
			while (scheduler.active_list.size() < Config.Get.MaxClientPerFile && scheduler.waiting_list.isEmpty() == false) {
				scheduler.active_list.add(scheduler.waiting_list.remove(0));
			}
			if (scheduler.active_list.contains(scheduler.current) == false) {
				if (scheduler.active_list.isEmpty()) {
					scheduler.current = null;
				} else {
					scheduler.current = scheduler.active_list.get(0);
					for (ClientSlot candidate : scheduler.active_list) {
						if (candidate.stalled == false) {
							scheduler.current = candidate;
							break;
						}
					}
					scheduler.turn_deadline = System.currentTimeMillis() + Config.Get.TurnTimeoutSec * 1000L;
				}
			}
			scheduler.notifyAll();
			if (scheduler.active_list.isEmpty() && scheduler.waiting_list.isEmpty()) {
				file_scheduler_map.remove(slot.file_key, scheduler);
			}
		}
	}

	public static void start() {
		try {
			Files.createDirectories(Config.Dir.Tmp);
			Files.createDirectories(Config.Dir.Data);

			connection_semaphore = new Semaphore(Config.Get.MaxConnection);

			HttpServer server = HttpServer.create(new InetSocketAddress(Config.Get.Host, Config.Get.Port), 0);
			server.createContext("/", new HttpHandler() {
				@Override
				public void handle(HttpExchange exchange) throws IOException {
					handle_request(exchange);
				}
			});
			server.setExecutor(Executors.newCachedThreadPool());
			server.start();
			Main.logger.print(SeverityLevel.Ok, "[ GET ] " + Config.Get.Host + ":" + Config.Get.Port + " で待ち受け開始");
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ GET ] 起動に失敗しました");
		}
	}

	private static void handle_request(HttpExchange exchange) {
		String ip = client_ip(exchange);
		AtomicInteger ip_connection = ip_connection_map.computeIfAbsent(ip, key -> new AtomicInteger(0));

		//同時接続数制限。溢れたら即座に429で返す（キューに溜めない）
		if (connection_semaphore.tryAcquire() == false) {
			send_status_quiet(exchange, 429);
			exchange.close();
			return;
		}
		if (ip_connection.incrementAndGet() > Config.Get.MaxConnectionPerIp) {
			ip_connection.decrementAndGet();
			connection_semaphore.release();
			send_status_quiet(exchange, 429);
			exchange.close();
			return;
		}

		try {
			String method = exchange.getRequestMethod();
			if (method.equals("GET") == false && method.equals("HEAD") == false) {
				send_status_quiet(exchange, 405);
				return;
			}

			//パスからバケット名とリンク名を取り出す
			String path = decode_path(exchange.getRequestURI().getRawPath());
			if (path.startsWith("/")) path = path.substring(1);
			int slash = path.indexOf('/');
			if (slash < 0) {
				send_status_quiet(exchange, 404);
				return;
			}
			String bucket = path.substring(0, slash);
			String name = path.substring(slash + 1);
			if (bucket.equals("") || name.equals("")) {
				send_status_quiet(exchange, 404);
				return;
			}

			//圧縮ワーカーはCOMPRESS列のcommit後に素の実体を消すため、DBを読んだ直後に
			//実体が圧縮済み（_CP）へ切り替わって素が消えることがある（バースト時の
			//ローテーション待ちで窓が広がる）。実体が無ければDBを読み直して1回だけ再試行し、
			//それでも無ければ404にする（存在を漏らさない）
			for (int attempt = 0; attempt < 2; attempt++) {
				LinkInfo info = find_public_link(bucket, name);
				if (info == null || Files.exists(info.path) == false) {
					if (info != null) {
						Main.logger.print(SeverityLevel.Error, "[ GET ] リンクの実体がありません: " + info.path);
					}
					send_status_quiet(exchange, 404);
					return;
				}
				try {
					send_file(exchange, info, method.equals("HEAD"));
					return;
				} catch (FileNotFoundException ex) {
					//応答ヘッダーを送る前の実体消失だけがここに来る（send_file側で保証）
					if (attempt == 1) {
						Main.logger.print(SeverityLevel.Error, "[ GET ] リンクの実体がありません: " + ex.getMessage());
						send_status_quiet(exchange, 404);
						return;
					}
				}
			}
		} catch (IOException ex) {
			if (is_client_disconnect(ex)) {
				//Range切り替え等でクライアントが切るのは正常挙動なので何も出さない
			} else {
				ex.printStackTrace();
				send_status_quiet(exchange, 500);
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			send_status_quiet(exchange, 500);
		} finally {
			ip_connection.decrementAndGet();
			connection_semaphore.release();
			exchange.close();
		}
	}

	//公開リンクを探す。削除済み・非公開・不存在は全てnull（404）
	private static LinkInfo find_public_link(String bucket, String name) throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT l.`ID` AS LINK_ID, l.`FILE` AS FILE_ID, l.`IS_PROCESSED` AS PROCESSED, "
				+ "f.`HASH` AS HASH, f.`MIMETYPE` AS MIMETYPE, f.`COMPRESS` AS COMPRESS, f.`SIZE` AS SIZE, l.`CONTENT_TYPE` AS CONTENT_TYPE, l.`CACHE_CONTROL` AS CACHE_CONTROL, l.`CONTENT_DISPOSITION` AS CONTENT_DISPOSITION, l.`CONTENT_ENCODING` AS CONTENT_ENCODING "
				+ "FROM `DATA_LINK` l LEFT JOIN `DATA_FILE` f ON f.`ID` = l.`FILE` "
				+ "WHERE l.`BUCKET` = ? AND l.`NAME` = ? AND l.`IS_DELETED` = 0 AND l.`IS_PUBLIC` = 1;",
				new Object[] { bucket, name }
			);
			if (select.length == 0) return null;
			Map<String, SQLValue> row = select[0];

			LinkInfo info = new LinkInfo();
			info.mimetype = "application/octet-stream";
			//判定済みMIMETYPEを優先する。unknown・空文字ならリンク側の申告へ、それも無ければoctet-stream
			if (row.get("CONTENT_TYPE").is_null() == false && MimeType.is_unknown(row.get("CONTENT_TYPE").as_string()) == false) info.mimetype = row.get("CONTENT_TYPE").as_string();
			if (row.get("MIMETYPE").is_null() == false && MimeType.is_unknown(row.get("MIMETYPE").as_string()) == false) info.mimetype = row.get("MIMETYPE").as_string();
			if (row.get("CACHE_CONTROL").is_null() == false) info.cache_control = row.get("CACHE_CONTROL").as_string();
			if (row.get("CONTENT_DISPOSITION").is_null() == false) info.content_disposition = row.get("CONTENT_DISPOSITION").as_string();
			if (row.get("CONTENT_ENCODING").is_null() == false) info.content_encoding = row.get("CONTENT_ENCODING").as_string();

			if (row.get("FILE_ID").is_null() == false && bool_value(row.get("PROCESSED"))) {
				if (row.get("COMPRESS").is_null() == false) info.compress = CompressType.from_value((int)long_value(row.get("COMPRESS")));
				info.path = Compress.entity_path(long_value(row.get("FILE_ID")), info.compress);
				if (row.get("SIZE").is_null() == false) info.size = long_value(row.get("SIZE"));
				if (row.get("HASH").is_null() == false) info.etag = S3Auth.hex(row.get("HASH").as_byte());
			} else {
				//未処理リンクはtmp実体をそのまま配信する（アップロード直後のバースト対策）
				info.path = Config.Dir.Tmp.resolve(String.valueOf(long_value(row.get("LINK_ID"))));
			}
			if (info.etag == null) {
				//実体のサイズと更新時刻からETagを作る
				long size = 0;
				long modified = 0;
				if (Files.exists(info.path)) {
					size = Files.size(info.path);
					modified = Files.getLastModifiedTime(info.path).toMillis();
				}
				info.etag = "link-" + long_value(row.get("LINK_ID")) + "-" + size + "-" + modified;
			}
			return info;
		} finally {
			sql.close();
		}
	}

	private static void send_file(HttpExchange exchange, LinkInfo info, boolean head_only) throws Exception {
		//圧縮済みは解凍後のサイズ（SIZE列）で返す。Rangeも解凍後に対して効く。
		//JPEG XL実体は非可逆で、配信時にJPEGへ再エンコードした一時ファイルから送る。
		//その場合は実サイズを測り直す（djxlの版でサイズが変わっても壊れないように）
		Path[] temp_holder = new Path[1];
		try {
			send_file_inner(exchange, info, head_only, temp_holder);
		} finally {
			if (temp_holder[0] != null) Files.deleteIfExists(temp_holder[0]);
		}
	}

	private static void send_file_inner(HttpExchange exchange, LinkInfo info, boolean head_only, Path[] temp_holder) throws Exception {
		long total = info.size;
		if (total < 0) total = Files.size(info.path);
		String etag = "\"" + info.etag + "\"";

		//キャッシュ: 保存済みCache-Controlがあれば尊重し、無ければ長期immutable
		String cache_control = info.cache_control;
		if (cache_control == null) {
			cache_control = "public, max-age=" + Config.Get.CacheMaxAge + ", immutable";
		}

		exchange.getResponseHeaders().set("Content-Type", info.mimetype);
		exchange.getResponseHeaders().set("Cache-Control", cache_control);
		if (info.content_disposition != null) exchange.getResponseHeaders().set("Content-Disposition", info.content_disposition);
		if (info.content_encoding != null) exchange.getResponseHeaders().set("Content-Encoding", info.content_encoding);
		exchange.getResponseHeaders().set("ETag", etag);
		exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
		String last_modified_text = DateTimeFormatter.RFC_1123_DATE_TIME.withZone(ZoneOffset.UTC).format(last_modified(info.path));
		exchange.getResponseHeaders().set("Last-Modified", last_modified_text);

		//実体が圧縮確定等で消えていたら、ヘッダーを送る前にFileNotFoundExceptionで
		//呼び出し側へ戻し、DBを読み直して再試行させる
		if (Files.exists(info.path) == false) {
			throw new FileNotFoundException(info.path.toString());
		}

		//If-None-Matchが一致したら304（本文を送らない）
		String if_none_match = header_first(exchange, "if-none-match");
		if (if_none_match != null && (if_none_match.equals(etag) || if_none_match.equals("*"))) {
			exchange.sendResponseHeaders(304, -1);
			return;
		}

		if (head_only) {
			//HEADでもRangeがあれば206とContent-Rangeを返す（動画プレイヤーの探査対策。
			//圧縮実体は展開せずSIZE列のサイズに対して計算する）
			long[] head_range = parse_range(header_first(exchange, "range"), total);
			if (head_range != null && head_range[0] < 0) {
				exchange.getResponseHeaders().set("Content-Range", "bytes */" + total);
				send_status_quiet(exchange, 416);
				return;
			}
			long head_length = total;
			int head_status = 200;
			if (head_range != null) {
				exchange.getResponseHeaders().set("Content-Range", "bytes " + head_range[0] + "-" + head_range[1] + "/" + total);
				head_length = head_range[1] - head_range[0] + 1;
				head_status = 206;
			}
			exchange.getResponseHeaders().set("Content-Length", String.valueOf(head_length));
			exchange.sendResponseHeaders(head_status, -1);
			return;
		}

		//JPEG XL・AVIF実体は配信形式へ再エンコードした一時ファイルから送る（304・HEADでは展開しない）
		Path served_path = info.path;
		CompressType served_type = info.compress;
		if (info.compress == CompressType.JpegXl) {
			temp_holder[0] = Compress.decode_jpeg_xl_temp(info.path);
			served_path = temp_holder[0];
			served_type = CompressType.None;
			total = Files.size(served_path);
		} else if (info.compress == CompressType.Avif) {
			//MIMETYPE列が配信形式（WebPまたはJPEG）を示す
			temp_holder[0] = Compress.decode_avif_temp(info.path, info.mimetype);
			served_path = temp_holder[0];
			served_type = CompressType.None;
			total = Files.size(served_path);
		} else if (info.compress == CompressType.AvifLossless) {
			//MIMETYPE列が元の形式（PNG・WebP・BMP）を示す
			temp_holder[0] = Compress.decode_avif_lossless_temp(info.path, info.mimetype);
			served_path = temp_holder[0];
			served_type = CompressType.None;
			total = Files.size(served_path);
		}

		//Range。If-RangeがETag・Last-Modifiedのどちらとも合わなければ
		//実体が変わったものとしてRangeを無視し全体を返す
		long start = 0;
		long end = total - 1;
		boolean range = false;
		String if_range = header_first(exchange, "if-range");
		boolean if_range_match = true;
		if (if_range != null && if_range.equals(etag) == false && if_range.equals(last_modified_text) == false) {
			if_range_match = false;
		}
		if (if_range_match) {
			long[] range_result = parse_range(header_first(exchange, "range"), total);
			if (range_result != null && range_result[0] < 0) {
				exchange.getResponseHeaders().set("Content-Range", "bytes */" + total);
				send_status_quiet(exchange, 416);
				return;
			}
			if (range_result != null) {
				start = range_result[0];
				end = range_result[1];
				range = true;
			}
		}
		long length = 0;
		if (total > 0) length = end - start + 1;
		if (range) {
			exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + total);
		}

		//実体はローテーション待ちの前に開く。待ちの間に圧縮が確定して素が消えても、
		//開いたままのファイルからは読み続けられる。開く時点で既に無ければ
		//FileNotFoundExceptionで呼び出し側へ戻し、DBを読み直して再試行させる
		//（応答ヘッダーはまだ送っていない）
		try (InputStream in = Compress.open_input(served_path, served_type)) {
			//同一ファイルは最大MaxClientPerFileクライアントずつ、1ブロックずつローテーションで送る
			ClientSlot slot = acquire_slot(info.path.toString());
			if (slot == null) {
				//待ち行列が溢れた、または待ち時間切れ
				exchange.getResponseHeaders().set("Retry-After", "5");
				send_status_quiet(exchange, 503);
				return;
			}
			try {
				int status = 200;
				if (range) status = 206;
				exchange.sendResponseHeaders(status, length);
				try (OutputStream out = exchange.getResponseBody()) {
					in.skipNBytes(start);
					byte[] buffer = new byte[Config.Get.BlockSize];
					long remain = length;
					while (remain > 0) {
						int read = in.read(buffer, 0, (int)Math.min(buffer.length, remain));
						if (read < 0) break;
						wait_turn(slot);
						out.write(buffer, 0, read);
						out.flush();
						pass_turn(slot);
						remain -= read;
					}
				}
			} catch (IOException ex) {
				if (is_client_disconnect(ex) == false) throw ex;
				//動画のRange切り替え等でクライアントが切るのは正常挙動なので何も出さない。
				//ローテーションの枠はfinallyのrelease_slotで返り、番も次の相手へ回る
			} finally {
				release_slot(slot);
			}
		}
	}

	//Rangeヘッダーを開始・終了位置に直す。読めない形・複数範囲はnull（Range無視で全体配信）、
	//範囲外は{-1, -1}（416用）を返す
	private static long[] parse_range(String range_header, long total) {
		if (range_header == null || range_header.startsWith("bytes=") == false) return null;
		String spec = range_header.substring("bytes=".length()).trim();
		int dash = spec.indexOf('-');
		if (dash < 0) return null;
		long start = 0;
		long end = total - 1;
		try {
			String start_text = spec.substring(0, dash).trim();
			String end_text = spec.substring(dash + 1).trim();
			if (start_text.equals("")) {
				long suffix = Long.parseLong(end_text);
				start = Math.max(0, total - suffix);
			} else {
				start = Long.parseLong(start_text);
				if (end_text.equals("") == false) end = Long.parseLong(end_text);
			}
		} catch (NumberFormatException ex) {
			return null;
		}
		if (start > end || start >= total) return new long[] { -1, -1 };
		if (end >= total) end = total - 1;
		return new long[] { start, end };
	}

	private static Instant last_modified(Path path) {
		try {
			return Files.getLastModifiedTime(path).toInstant();
		} catch (Exception ex) {
			return Instant.EPOCH;
		}
	}

	private static long long_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Number) return ((Number)object).longValue();
		//BOOLEAN列はBooleanで返る（文字列化すると"true"/"false"になる）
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
		return "1".equals(String.valueOf(object)) || "true".equalsIgnoreCase(String.valueOf(object));
	}

	//IP制限に使うクライアントIP。NGINX等の後ろでは接続元がプロキシになるため、
	//TRUST_FORWARDED有効時かつ接続元がTRUSTED_PROXYに一致する場合のみ
	//Forwarded（RFC 7239）のfor=を信用する。直接アクセスでの偽装は信用しない。
	//Forwardedが無い・読めない場合はX-Forwarded-Forの先頭を見る
	private static String client_ip(HttpExchange exchange) {
		String remote_ip = exchange.getRemoteAddress().getAddress().getHostAddress();
		if (Config.Get.TrustForwarded == false) return remote_ip;
		if (is_trusted_proxy(remote_ip) == false) return remote_ip;

		List<String> forwarded_list = exchange.getRequestHeaders().get("forwarded");
		if (forwarded_list != null) {
			for (String forwarded : forwarded_list) {
				String ip = parse_forwarded(forwarded);
				if (ip != null) return ip;
			}
		}
		String x_forwarded_for = header_first(exchange, "x-forwarded-for");
		if (x_forwarded_for != null) {
			String ip = normalize_ip(x_forwarded_for.split(",")[0].trim());
			if (ip != null) return ip;
		}
		return remote_ip;
	}

	private static boolean is_trusted_proxy(String remote_ip) {
		String normalized = normalize_ip(remote_ip);
		if (normalized == null) return false;
		for (String trusted : Config.Get.TrustedProxy.split(",")) {
			String trusted_normalized = normalize_ip(trusted.trim());
			if (trusted_normalized != null && trusted_normalized.equals(normalized)) return true;
		}
		return false;
	}

	//Forwardedヘッダーの最初の要素のfor=を取り出す。読めなければnull
	private static String parse_forwarded(String forwarded) {
		if (forwarded == null) return null;
		for (String element : split_outside_quote(forwarded, ',')) {
			for (String param : split_outside_quote(element, ';')) {
				String trimmed = param.trim();
				int equal = trimmed.indexOf('=');
				if (equal < 0) continue;
				if (trimmed.substring(0, equal).trim().equalsIgnoreCase("for") == false) continue;
				String value = trimmed.substring(equal + 1).trim();
				if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
					value = value.substring(1, value.length() - 1).replace("\\\"", "\"").replace("\\\\", "\\");
				}
				return normalize_ip(value);
			}
			//最初の要素にfor=が無ければそれ以上見ない
			return null;
		}
		return null;
	}

	private static ArrayList<String> split_outside_quote(String text, char delimiter) {
		ArrayList<String> result_list = new ArrayList<>();
		StringBuilder sb = new StringBuilder();
		boolean in_quote = false;
		for (int i = 0; i < text.length(); i++) {
			char c = text.charAt(i);
			if (c == '"' && (i == 0 || text.charAt(i - 1) != '\\')) in_quote = in_quote == false;
			if (c == delimiter && in_quote == false) {
				result_list.add(sb.toString());
				sb.setLength(0);
			} else {
				sb.append(c);
			}
		}
		result_list.add(sb.toString());
		return result_list;
	}

	//IPリテラルだけを正規化して返す。ポート・角括弧は外す。
	//unknownや難読化識別子（_で始まる）、ホスト名はnull（DNS解決はしない）
	private static String normalize_ip(String value) {
		if (value == null) return null;
		String ip = value.trim();
		if (ip.startsWith("[")) {
			int close = ip.indexOf(']');
			if (close < 0) return null;
			ip = ip.substring(1, close);
		} else if (ip.indexOf(':') >= 0 && ip.indexOf(':') == ip.lastIndexOf(':')) {
			//IPv4:ポート形式
			ip = ip.substring(0, ip.indexOf(':'));
		}
		boolean ipv4 = ip.matches("[0-9]+\\.[0-9]+\\.[0-9]+\\.[0-9]+");
		boolean ipv6 = ip.indexOf(':') >= 0 && ip.matches("[0-9a-fA-F:.]+");
		if (ipv4 == false && ipv6 == false) return null;
		try {
			return java.net.InetAddress.getByName(ip).getHostAddress();
		} catch (Exception ex) {
			return null;
		}
	}

	private static String header_first(HttpExchange exchange, String name) {
		List<String> list = exchange.getRequestHeaders().get(name);
		if (list == null || list.isEmpty()) return null;
		return list.get(0);
	}

	private static String decode_path(String raw_path) {
		if (raw_path == null) return "";
		String[] segment_list = raw_path.split("/", -1);
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < segment_list.length; i++) {
			if (i > 0) sb.append("/");
			sb.append(S3Auth.url_decode(segment_list[i]));
		}
		return sb.toString();
	}

	//クライアント切断によるIOExceptionか。配信中のBroken pipe等は異常ではない
	private static boolean is_client_disconnect(IOException ex) {
		String message = String.valueOf(ex.getMessage());
		return message.contains("Broken pipe") || message.contains("Connection reset");
	}

	private static void send_status_quiet(HttpExchange exchange, int status) {
		try {
			if (status == 429) exchange.getResponseHeaders().set("Retry-After", "1");
			if (exchange.getRequestMethod().equals("HEAD")) {
				exchange.sendResponseHeaders(status, -1);
				return;
			}
			byte[] body = (status + "\n").getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().set("Content-Type", "text/plain");
			exchange.sendResponseHeaders(status, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		} catch (Exception ex) {
			//送信失敗は握り潰す（接続が切れている等）
		}
	}
}
