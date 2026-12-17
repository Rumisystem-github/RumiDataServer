package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.nio.file.*;
import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.bouncycastle.crypto.digests.Blake3Digest;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Type.CompressType;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.*;

public class FilerWorker {
	private static LinkedBlockingQueue<Long> process_queue = new LinkedBlockingQueue<>();
	private static LinkedBlockingQueue<Long> delete_queue = new LinkedBlockingQueue<>();
	private static LinkedBlockingQueue<Long> compress_queue = new LinkedBlockingQueue<>();

	/**
	 * ファイラーのワーカーを起動します
	 * スレッドで起動してくれ。
	 */
	public static void start() {
		init();
		work();
	}

	/**
	 * 処理するキューを追加します
	 */
	public static void add_process_queue(long link_id) throws InterruptedException {
		process_queue.put(link_id);
	}

	/**
	 * 削除キューを追加します
	 */
	public static void add_delete_queue(long link_id) throws InterruptedException {
		delete_queue.put(link_id);
	}

	/**
	 * 圧縮キューを追加します（ファイルID）
	 */
	public static void add_compress_queue(long file_id) throws InterruptedException {
		compress_queue.put(file_id);
	}

	/**
	 * 初期化
	 */
	private static void init() {
		Main.logger.print(SeverityLevel.Informational, "ワーカーのためのデータを集めています");
		try {
			SQLC sql = SQL.new_connection();

			//処理中
			Map<String, SQLValue>[] process_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_PROCESSED` = 0;", new Object[0]);
			for (Map<String, SQLValue> row : process_select) {
				process_queue.put(long_value(row.get("ID")));
			}

			//削除中
			Map<String, SQLValue>[] deleted_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_DELETED` = 1;", new Object[0]);
			for (Map<String, SQLValue> row : deleted_select) {
				delete_queue.put(long_value(row.get("ID")));
			}

			//MimeType未判定（空文字）の既存ファイルを遡及判定する
			backfill_mimetype(sql);

			//圧縮途中で落ちた残骸を片付ける
			cleanup_compress_orphan(sql);

			//圧縮未処理のテキストファイルを圧縮キューへ集める（遡及圧縮）。
			//IS_COMPRESSEDは小さくならず破棄した場合も立つので、再試行はしない
			Map<String, SQLValue>[] compress_select = sql.select_execute(
				"SELECT `ID`, `MIMETYPE` FROM `DATA_FILE` WHERE `IS_COMPRESSED` = 0 AND `COMPRESS` = ?;",
				new Object[] { CompressType.None.v }
			);
			for (Map<String, SQLValue> row : compress_select) {
				String mimetype = null;
				if (row.get("MIMETYPE").is_null() == false) mimetype = row.get("MIMETYPE").as_string();
				if (Compress.is_text_mimetype(mimetype)) {
					compress_queue.put(long_value(row.get("ID")));
				}
			}

			sql.close();
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "ワーカーのためのデータ集めに失敗！");
		}
	}

	/**
	 * MIMETYPEが空文字の既存DATA_FILEを実ファイルから判定して埋める。
	 * unknownで確定した行は毎回読み直さないよう対象にしない。
	 * 圧縮済み実体は素の型が読めないので対象外。
	 */
	private static void backfill_mimetype(SQLC sql) throws Exception {
		Map<String, SQLValue>[] file_select = sql.select_execute(
			"SELECT `ID` FROM `DATA_FILE` WHERE `MIMETYPE` = '' AND `COMPRESS` = ?;",
			new Object[] { CompressType.None.v }
		);
		if (file_select.length == 0) return;

		int count = 0;
		for (Map<String, SQLValue> row : file_select) {
			long file_id = long_value(row.get("ID"));
			Path path = Config.Dir.Data.resolve(String.valueOf(file_id));
			if (Files.exists(path) == false) continue;

			//拡張子の補助にリンク名を1件借りる
			String name = null;
			Map<String, SQLValue>[] link_select = sql.select_execute(
				"SELECT `NAME` FROM `DATA_LINK` WHERE `FILE` = ? LIMIT 1;",
				new Object[] { file_id }
			);
			if (link_select.length > 0) name = link_select[0].get("NAME").as_string();

			String mimetype = MimeType.detect(path, name);
			sql.update_execute("UPDATE `DATA_FILE` SET `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { mimetype, file_id });
			count += 1;
		}
		sql.commit();
		Main.logger.print(SeverityLevel.Informational, "[ FILER ] MimeType未判定のファイル" + count + "件を遡及判定しました");
	}

	/**
	 * 圧縮途中で落ちた残骸を片付ける。
	 * COMPRESS=Noneなのに_CPが有る（列更新前に落ちた）→_CPを消す。
	 * COMPRESS=Zstdなのに素が残っている（列更新後に落ちた）→素を消す。
	 * 行が無い_CPも消す。
	 */
	private static void cleanup_compress_orphan(SQLC sql) throws Exception {
		if (Files.exists(Config.Dir.Data) == false) return;
		try (java.util.stream.Stream<Path> stream = Files.list(Config.Dir.Data)) {
			for (Path path : (Iterable<Path>)stream::iterator) {
				String name = path.getFileName().toString();
				if (name.endsWith("_CP") == false) continue;
				long file_id;
				try {
					file_id = Long.parseLong(name.substring(0, name.length() - 3));
				} catch (NumberFormatException ex) {
					continue;
				}
				Map<String, SQLValue>[] select = sql.select_execute(
					"SELECT `COMPRESS` FROM `DATA_FILE` WHERE `ID` = ?;",
					new Object[] { file_id }
				);
				if (select.length == 0 || long_value(select[0].get("COMPRESS")) == CompressType.None.v) {
					Files.deleteIfExists(path);
				} else {
					//圧縮済みが正なので素の残りを消す
					Files.deleteIfExists(Config.Dir.Data.resolve(String.valueOf(file_id)));
				}
			}
		}
	}

	/**
	 * ワーカーのメインループ
	 */
	private static void work() {
		try {
			while (true) {
				boolean did_work = false;

				Long process_link_id = process_queue.poll();
				if (process_link_id != null) {
					process_work(process_link_id);
					did_work = true;
				}

				Long delete_link_id = delete_queue.poll();
				if (delete_link_id != null) {
					delete_work(delete_link_id);
					did_work = true;
				}

				Long compress_file_id = compress_queue.poll();
				if (compress_file_id != null) {
					compress_work(compress_file_id);
					did_work = true;
				}

				//何も無ければ1秒待つ（反応速度は不要）
				if (did_work == false) {
					Long link_id = process_queue.poll(1, TimeUnit.SECONDS);
					if (link_id != null) process_work(link_id);
				}
			}
		} catch (InterruptedException ex) {
			return;
		}
	}

	/**
	 * テキストファイルのzstd圧縮。
	 * _CPへ圧縮して書き、解凍ハッシュで検証し、COMPRESS列の更新をcommitしてから素を消す。
	 * 圧縮後が元以上なら_CPを破棄して素保存のまま（COMPRESS=None）。
	 * COMPRESS列は実体の形式、IS_COMPRESSEDは圧縮処理済み（破棄した場合も含む）を示す。
	 * ※冪等性大事: どこで落ちても再実行で壊れない
	 */
	private static void compress_work(long file_id) {
		try {
			SQLC sql = SQL.new_connection();
			try {
				Map<String, SQLValue>[] select = sql.select_execute(
					"SELECT `COMPRESS`, `IS_COMPRESSED`, `MIMETYPE`, `SIZE`, `HASH` FROM `DATA_FILE` WHERE `ID` = ?;",
					new Object[] { file_id }
				);
				if (select.length == 0) return;
				if (long_value(select[0].get("IS_COMPRESSED")) != 0) return;
				if (long_value(select[0].get("COMPRESS")) != CompressType.None.v) {
					//実体は圧縮済み形式なのにフラグが立っていない行（移行前等）は揃える
					sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
					sql.commit();
					return;
				}
				String mimetype = null;
				if (select[0].get("MIMETYPE").is_null() == false) mimetype = select[0].get("MIMETYPE").as_string();
				if (Compress.is_text_mimetype(mimetype) == false) return;
				long size = long_value(select[0].get("SIZE"));
				byte[] hash = select[0].get("HASH").as_byte();

				Path plain_path = Compress.entity_path(file_id, CompressType.None);
				Path cp_path = Compress.entity_path(file_id, CompressType.Zstd);
				if (Files.exists(plain_path) == false) {
					Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の実体が無いので圧縮をスキップします");
					return;
				}

				//前回の残りがあれば消してから書く
				Files.deleteIfExists(cp_path);
				long compressed_size = Compress.compress_file(plain_path, cp_path);

				//圧縮前のほうが小さければ圧縮は破棄する。
				//処理済みとして記録し、起動のたびに再試行しない
				if (compressed_size >= size) {
					Files.deleteIfExists(cp_path);
					sql.update_execute("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id });
					sql.commit();
					return;
				}

				//解凍してハッシュが元と一致するか検証する
				Blake3Digest digest = new Blake3Digest(256);
				try (java.io.InputStream in = Compress.open_input(cp_path, CompressType.Zstd)) {
					byte[] buffer = new byte[65536];
					int rl;
					while ((rl = in.read(buffer)) != -1) {
						digest.update(buffer, 0, rl);
					}
				}
				byte[] verify_hash = new byte[32];
				digest.doFinal(verify_hash, 0);
				if (java.util.Arrays.equals(hash, verify_hash) == false) {
					Files.deleteIfExists(cp_path);
					Main.logger.print(SeverityLevel.Error, "[ FILER ] ファイル<" + file_id + ">の圧縮検証に失敗したので破棄しました");
					return;
				}

				//COMPRESS列を切り替えてcommitしてから素を消す。
				//commit前に落ちれば_CPが残骸として起動時に消え、素が正のまま。
				//commit後に落ちれば素が残骸として起動時に消え、_CPが正になる
				sql.update_execute("UPDATE `DATA_FILE` SET `COMPRESS` = ?, `IS_COMPRESSED` = 1 WHERE `ID` = ?;", new Object[] { CompressType.Zstd.v, file_id });
				sql.commit();
				Files.deleteIfExists(plain_path);

				Main.logger.print(SeverityLevel.Ok, "[ FILER ] ファイル<" + file_id + ">をzstd圧縮しました（" + size + "→" + compressed_size + "バイト）");
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾌｧｲﾙ<" + file_id + ">の圧縮に失敗しました。");
		}
	}

	/**
	 * 処理
	 * ※冪等性大事
	 */
	private static void process_work(long link_id) {
		Blake3Digest digest = new Blake3Digest(256);
		byte[] buffer = new byte[8192];
		int rl;

		Path path = Config.Dir.Tmp.resolve(String.valueOf(link_id));
		int phase = 0;//←冪等性のために用意したけど不要だったかも

		//無いと思うがファイルがなければ無視
		if (Files.exists(path) == false) return;

		try {
			//ファイルを開く(フェーズ0)
			FileInputStream fis = new FileInputStream(path.toFile());
			phase += 1;

			//ハッシュ値計算(フェーズ1)。ついでにMimeType判定用の先頭も取る
			byte[] head = new byte[MimeType.HEAD_SIZE];
			int head_length = 0;
			while ( ( rl = fis.read(buffer) ) != -1 ) {
				digest.update(buffer, 0, rl);
				if (head_length < MimeType.HEAD_SIZE) {
					int copy_length = Math.min(rl, MimeType.HEAD_SIZE - head_length);
					System.arraycopy(buffer, 0, head, head_length, copy_length);
					head_length += copy_length;
				}
			}
			fis.close();
			phase += 1;

			//ハッシュ値(フェーズ2)
			byte[] hash = new byte[32];
			digest.doFinal(hash, 0);
			phase += 1;

			//SQL(フェーズ3)
			SQLC sql = SQL.new_connection();
			phase += 1;

			try {
				//MimeType判定（拡張子の補助にリンク名を使う）
				String link_name = null;
				Map<String, SQLValue>[] link_select = sql.select_execute("SELECT `NAME` FROM `DATA_LINK` WHERE `ID` = ?;", new Object[] { link_id });
				if (link_select.length > 0) link_name = link_select[0].get("NAME").as_string();
				String mimetype = MimeType.detect(head, head_length, link_name);

				//ファイルテーブルから、ハッシュ値で検索をかける(フェーズ4)
				Map<String, SQLValue>[] file_select = sql.select_execute("SELECT `ID`, `MIMETYPE` FROM `DATA_FILE` WHERE `HASH` = ?;", new Object[] { hash });
				phase += 1;

				long file_id;
				//同じハッシュ値のファイルは有る？
				if (file_select.length == 0) {
					//無い
					file_id = SnowFlake.gen();

					//無いので新規にファイルを登録する(フェーズ5)
					sql.update_execute("INSERT INTO `DATA_FILE` (`ID`, `COMPRESS`, `MIMETYPE`, `SIZE`, `HASH`) VALUES (?, ?, ?, ?, ?)", new Object[] {
						file_id, CompressType.None.v, mimetype, path.toFile().length(), hash
					});
					phase += 1;

					//リンクにファイルを紐付ける(フェーズ6)
					sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });
					phase += 1;

					//tmpにあるリンクをファイルとして移動する(フェーズ7)
					Files.move(path, Config.Dir.Data.resolve(String.valueOf(file_id)));
					phase += 1;

					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">として新規登録しました");
				} else {
					//有る
					file_id = long_value(file_select[0].get("ID"));

					//既存ファイルのMimeTypeが未判定なら今回の判定で埋める
					String existing_mimetype = null;
					if (file_select[0].get("MIMETYPE").is_null() == false) existing_mimetype = file_select[0].get("MIMETYPE").as_string();
					if (MimeType.is_unknown(existing_mimetype) && MimeType.is_unknown(mimetype) == false) {
						sql.update_execute("UPDATE `DATA_FILE` SET `MIMETYPE` = ? WHERE `ID` = ?;", new Object[] { mimetype, file_id });
					}

					//あるのでリンクをファイルに紐付ける(フェーズ5)
					sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });
					phase += 1;

					//既存のtmpにあるリンクを削除する(フェーズ6)
					Files.delete(path);
					phase += 1;

					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">に紐づけました。");
				}

				sql.commit();

				//テキストなら圧縮キューへ（対象判定はcompress_work側）
				compress_queue.put(file_id);
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾘﾝｸ<"+link_id+">の処理を試行しましたが、ﾌｪｰｽﾞ"+phase+"で失敗しました。");
		}
	}

	private static void delete_work(long link_id) {
		try {
			SQLC sql = SQL.new_connection();

			try {
				//削除予定のリンクのファイルIDを取る
				Map<String, SQLValue>[] link_select = sql.select_execute("SELECT `FILE` FROM `DATA_LINK` WHERE `ID` = ?;", new Object[] { link_id });
				if (link_select.length == 0) return;
				long file_id = long_value(link_select[0].get("FILE"));

				//リンクを物理削除
				sql.update_execute("DELETE FROM `DATA_LINK` WHERE `ID` = ? LIMIT 1;", new Object[] { link_id });

				//同じファイルIDを参照しているリンクが有るか？
				Map<String, SQLValue>[] link_fileid_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `FILE` = ?;", new Object[] { file_id });
				if (link_fileid_select.length == 0) {
					//参照しているファイルはないのでファイルも消す
					sql.update_execute("DELETE FROM `DATA_FILE` WHERE `ID` = ? LIMIT 1;", new Object[] { file_id });

					//データも物理削除（素と圧縮済みの両方）
					Files.deleteIfExists(Compress.entity_path(file_id, CompressType.None));
					Files.deleteIfExists(Compress.entity_path(file_id, CompressType.Zstd));

					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を削除し、ファイル<"+file_id+">を物理削除しました");
				} else {
					Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を物理削除しました");
				}

				sql.commit();
			} catch (Exception ex) {
				sql.rollback();
				throw ex;
			} finally {
				sql.close();
			}
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾘﾝｸ<"+link_id+">の削除を試行しましたが、失敗しました。");
		}
	}

	//DBの列型でInteger/Long等が変わるので、Number経由で読む（TINYINTのCOMPRESS等）
	private static long long_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Number) return ((Number)object).longValue();
		return Long.parseLong(String.valueOf(object));
	}
}
