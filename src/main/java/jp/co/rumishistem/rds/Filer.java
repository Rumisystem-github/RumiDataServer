package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.*;
import java.util.concurrent.LinkedBlockingQueue;

import org.bouncycastle.crypto.digests.Blake3Digest;

import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Type.CompressType;
import jp.co.rumishistem.rds.Type.FilerUploadSession;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.*;

public class Filer {
	private static Map<UUID, FilerUploadSession> upload_session = new HashMap<>();
	private static LinkedBlockingQueue<Long> process_queue = new LinkedBlockingQueue<>();

	static {
		//初期化
		Main.logger.print(SeverityLevel.Informational, "ワーカーのためのデータを集めています");
		try {
			SQLC sql = SQL.new_connection();

			Map<String, SQLValue>[] select = sql.select_execute("SELECT `ID` FROM `DATA_LINK` WHERE `IS_PROCESSED` = 0;", new Object[0]);
			for (Map<String, SQLValue> row : select) {
				process_queue.put(row.get("ID").as_long());
			}

			sql.close();
		} catch (Exception ex) {
			ex.printStackTrace();
			Main.logger.print(SeverityLevel.Error, "ワーカーのためのデータ集めに失敗！");
		}

		//ワーカースレッド
		new Thread(new Runnable() {
			@Override
			public void run() {
				Blake3Digest digest = new Blake3Digest(256);
				byte[] buffer = new byte[8192];
				int rl;

				try {
					while (true) {
						long link_id = process_queue.take();
						Path path = Config.Dir.Tmp.resolve(String.valueOf(link_id));

						//無いと思うがファイルがなければ無視
						if (Files.exists(path) == false) continue;

						FileInputStream fis = null;

						try {
							fis = new FileInputStream(path.toFile());

							while ( ( rl = fis.read(buffer) ) != -1 ) {
								digest.update(buffer, 0, rl);
							}

							fis.close();

							//ハッシュ値
							byte[] hash = new byte[32];
							digest.doFinal(hash, 0);

							SQLC sql = SQL.new_connection();

							//同じハッシュ値のファイルが有るか？
							Map<String, SQLValue>[] file_select = sql.select_execute("SELECT `ID` FROM `DATA_FILE` WHERE `HASH` = ?;", new Object[] { hash });
							if (file_select.length == 0) {
								//無いので保存する
								long file_id = SnowFlake.gen();

								sql.update_execute("INSERT INTO `DATA_FILE` (`ID`, `COMPRESS`, `MIMETYPE`, `SIZE`, `HASH`) VALUES (?, ?, ?, ?, ?)", new Object[] {
									file_id, CompressType.None.v, "", path.toFile().length(), hash
								});

								sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });

								Files.move(path, Config.Dir.Data.resolve(String.valueOf(file_id)));

								Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">として新規登録しました");
							} else {
								//あるので書き換える
								long file_id = file_select[0].get("ID").as_long();
								sql.update_execute("UPDATE `DATA_LINK` SET `FILE` = ?, `IS_PROCESSED` = 1 WHERE `ID` = ?;", new Object[] { file_id, link_id });

								Files.delete(path);

								Main.logger.print(SeverityLevel.Ok, "[ FILER ] リンク<" + link_id + ">を処理し、ファイル<" + file_id + ">に紐づけました。");
							}

							sql.commit();
							sql.close();
						} catch (Exception ex) {
							ex.printStackTrace();

							try {
								if (fis != null) fis.close();
							} catch (IOException ex2) {
							}

							continue;
						}
					}
				} catch (InterruptedException ex) {
					return;
				}
			}
		}).start();

		//NOTE: 計算系を別スレッドにする理由→大量アップロードで計算資源が食い尽くされるのを防ぐため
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
		process_queue.put(session.link_id);
	}
}
