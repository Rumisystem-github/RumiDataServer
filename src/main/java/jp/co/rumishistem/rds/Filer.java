package jp.co.rumishistem.rds;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import jp.co.rumishistem.rds.Type.FilerUploadSession;
import su.rumishistem.rumi_java_sql.*;

public class Filer {
	private static Map<UUID, FilerUploadSession> upload_session = new ConcurrentHashMap<>();

	public static void start() {
		//ワーカースレッド
		new Thread(new Runnable() {
			@Override
			public void run() {
				FilerWorker.start();
			}
		}).start();
	}

	/**
	 * アップロードを初期化します。
	 * 
	 * @param bucket バケット名
	 * @param name リンク名
	 */
	public static UUID upload_prepare(String bucket, String name) throws IOException {
		return upload_prepare(bucket, name, false);
	}

	/**
	 * アップロードを初期化します。
	 * 
	 * @param bucket バケット名
	 * @param name リンク名
	 * @param is_public 公開するか
	 */
	public static UUID upload_prepare(String bucket, String name, boolean is_public) throws IOException {
		UUID id = UUID.randomUUID();

		upload_session.put(id, new FilerUploadSession(bucket, name, is_public));

		return id;
	}

	/**
	 * アップロードします。
	 * 
	 * @param id ID
	 * @param data データ
	 */
	public static void upload_add(UUID id, byte[] data) throws IOException {
		final FilerUploadSession session = upload_session.get(id);
		if (session == null) throw new IllegalArgumentException("アップロードセッションが見つかりません: " + id.toString());
		session.write(data);
	}

	/**
	 * アップロードを終了する
	 * 
	 * @param id ID
	 */
	public static void upload_end(UUID id) throws IOException, SQLException, InterruptedException {
		final FilerUploadSession session = upload_session.get(id);
		if (session == null) throw new IllegalArgumentException("アップロードセッションが見つかりません: " + id.toString());

		session.end();

		SQLC sql = SQL.new_connection();

		try {
			//バケットは外部キー先なので、未登録なら自動登録する
			sql.update_execute("INSERT IGNORE INTO `DATA_BUCKET` (`NAME`) VALUES (?);", new Object[] { session.bucket });
			sql.update_execute("INSERT INTO `DATA_LINK` (`ID`, `FILE`, `IS_PROCESSED`, `IS_DELETED`, `IS_PUBLIC`, `BUCKET_ID`, `NAME`) VALUES (?, NULL, 0, 0, ?, (SELECT `ID` FROM `DATA_BUCKET` WHERE `NAME` = ?), ?);", new Object[] {
				session.link_id,
				session.is_public,
				session.bucket,
				session.name
			});

			sql.commit();
		} catch (SQLException ex) {
			//セッションは残す。呼び出し側がupload_cancelで掃除する
			sql.rollback();
			throw ex;
		} finally {
			sql.close();
		}

		upload_session.remove(id);
		FilerWorker.add_process_queue(session.link_id);
	}

	/**
	 * アップロードを取り消す。セッションとtmpファイルを消す
	 *
	 * @param id ID
	 */
	public static void upload_cancel(UUID id) {
		final FilerUploadSession session = upload_session.remove(id);
		if (session == null) return;
		try {
			session.cancel();
		} catch (IOException ex) {
			ex.printStackTrace();
		}
	}

	/**
	 * 削除
	 * 
	 * @param bucket バケット名
	 * @param name リンク名
	 */
	public static void delete(String bucket, String name) throws SQLException, FileNotFoundException, InterruptedException {
		SQLC sql = SQL.new_connection();

		try {
			//探す
			Map<String, SQLValue>[] select = sql.select_execute("SELECT l.`ID` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? AND l.`NAME` = ?;", new Object[] { bucket, name });
			if (select.length == 0) throw new FileNotFoundException();

			long link_id = long_value(select[0].get("ID"));
			sql.update_execute("UPDATE `DATA_LINK` SET `IS_DELETED` = 1 WHERE `ID` = ?;", new Object[] { link_id });

			sql.commit();

			FilerWorker.add_delete_queue(link_id);
		} finally {
			sql.close();
		}
	}

	//DBの列型でInteger/Long等が変わるので、Number経由で読む（TINYINTのCOMPRESS等）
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
}
