package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.nio.file.*;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import org.bouncycastle.crypto.digests.Blake3Digest;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Type.CompressType;
import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.*;

public class FilerWorker {
	private static LinkedBlockingQueue<Long> process_queue = new LinkedBlockingQueue<>();
	//private static LinkedBlockingQueue<Long> delete_queue = new LinkedBlockingQueue<>();

	//NOTE: 計算系を別スレッドにする理由→大量アップロードで計算資源が食い尽くされるのを防ぐため

	/**
	 * ファイラーのワーカーを起動します
	 * スレッドで起動してくれ。
	 */
	public static void start() {
		init();
		process_work();
	}

	/**
	 * 処理するキューを追加します
	 */
	public static void add_process_queue(long link_id) throws InterruptedException {
		process_queue.put(link_id);
	}

	/**
	 * 初期化
	 */
	private static void init() {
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
	}

	/**
	 * 処理
	 * ※冪等性大事
	 */
	private static void process_work() {
		Blake3Digest digest = new Blake3Digest(256);
		byte[] buffer = new byte[8192];
		int rl;
		FileInputStream fis = null;

		try {
			while(true) {
				long link_id = process_queue.take();
				Path path = Config.Dir.Tmp.resolve(String.valueOf(link_id));
				int phase = 0;//←冪等性のために用意したけど不要だったかも

				//無いと思うがファイルがなければ無視
				if (Files.exists(path) == false) continue;

				try {
					//ファイルを開く(フェーズ0)
					fis = new FileInputStream(path.toFile());
					phase += 1;

					//ハッシュ値計算(フェーズ1)
					while ( ( rl = fis.read(buffer) ) != -1 ) {
						digest.update(buffer, 0, rl);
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
						//ファイルテーブルから、ハッシュ値で検索をかける(フェーズ4)
						Map<String, SQLValue>[] file_select = sql.select_execute("SELECT `ID` FROM `DATA_FILE` WHERE `HASH` = ?;", new Object[] { hash });
						phase += 1;

						//同じハッシュ値のファイルは有る？
						if (file_select.length == 0) {
							//無い
							long file_id = SnowFlake.gen();

							//無いので新規にファイルを登録する(フェーズ5)
							sql.update_execute("INSERT INTO `DATA_FILE` (`ID`, `COMPRESS`, `MIMETYPE`, `SIZE`, `HASH`) VALUES (?, ?, ?, ?, ?)", new Object[] {
								file_id, CompressType.None.v, "", path.toFile().length(), hash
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
					Main.logger.print(SeverityLevel.Error, "[ FILER ] ﾜｰｶｰはﾘﾝｸ<"+link_id+">の処理を試行しましたが、ﾌｪｰｽﾞ"+phase+"出失敗しました。");



					continue;
				}
			}
		} catch (InterruptedException ex) {
			return;
		}
	}
}
