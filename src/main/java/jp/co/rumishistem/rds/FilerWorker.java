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
	 * 初期化
	 */
	private static void init() {
		Main.logger.print(SeverityLevel.Informational, "ワーカーのためのデータを集めています");
		try {
			SQLC sql = SQL.new_connection();

			//処理中
			Map<String, SQLValue>[] process_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_PROCESSED` = 0;", new Object[0]);
			for (Map<String, SQLValue> row : process_select) {
				process_queue.put(row.get("ID").as_long());
			}

			//削除中
			Map<String, SQLValue>[] deleted_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_DELETED` = 1;", new Object[0]);
			for (Map<String, SQLValue> row : deleted_select) {
				delete_queue.put(row.get("ID").as_long());
			}

			//MimeType未判定（空文字）の既存ファイルを遡及判定する
			backfill_mimetype(sql);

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
			long file_id = row.get("ID").as_long();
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
	 * ワーカーのメインループ
	 */
	private static void work() {
		try {
			while (true) {
				Long process_link_id = process_queue.poll(1, TimeUnit.SECONDS);
				if (process_link_id != null) process_work(process_link_id);

				Long delete_link_id = delete_queue.poll(1, TimeUnit.SECONDS);
				if (delete_link_id != null) delete_work(delete_link_id);
			}
		} catch (InterruptedException ex) {
			return;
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

				//同じハッシュ値のファイルは有る？
				if (file_select.length == 0) {
					//無い
					long file_id = SnowFlake.gen();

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
					long file_id = file_select[0].get("ID").as_long();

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
				long file_id = link_select[0].get("FILE").as_long();

				//リンクを物理削除
				sql.update_execute("DELETE FROM `DATA_LINK` WHERE `ID` = ? LIMIT 1;", new Object[] { link_id });

				//同じファイルIDを参照しているリンクが有るか？
				Map<String, SQLValue>[] link_fileid_select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `FILE` = ?;", new Object[] { file_id });
				if (link_fileid_select.length == 0) {
					//参照しているファイルはないのでファイルも消す
					sql.update_execute("DELETE FROM `DATA_FILE` WHERE `ID` = ? LIMIT 1;", new Object[] { file_id });

					//データも物理削除
					Files.delete(Config.Dir.Data.resolve(String.valueOf(file_id)));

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
}
