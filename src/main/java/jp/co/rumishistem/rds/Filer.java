package jp.co.rumishistem.rds;

import java.io.IOException;
import java.sql.SQLException;
import java.util.*;
import jp.co.rumishistem.rds.Type.FilerUploadSession;
import su.rumishistem.rumi_java_sql.*;

public class Filer {
	private static Map<UUID, FilerUploadSession> upload_session = new HashMap<>();
	

	static {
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
		UUID id = UUID.randomUUID();

		upload_session.put(id, new FilerUploadSession(bucket, name));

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

		sql.update_execute("INSERT INTO `DATA_LINK` (`ID`, `FILE`, `IS_PROCESSED`, `BUCKET`, `NAME`) VALUES (?, NULL, 0, ?, ?);", new Object[] {
			session.link_id,
			session.bucket,
			session.name
		});

		sql.commit();
		sql.close();

		upload_session.remove(id);
		FilerWorker.add_process_queue(session.link_id);
	}
}
