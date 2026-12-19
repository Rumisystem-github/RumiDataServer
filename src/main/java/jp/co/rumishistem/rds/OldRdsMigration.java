package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;

import su.rumishistem.rumi_java_logger.SeverityLevel;
import su.rumishistem.rumi_java_sql.*;

/**
 * 旧RDSから新RDSへの移行プログラム
 * TODO:移管完了後に消す
 *
 * 冪等性の担保:
 * - 1件の失敗で全体を止めない。失敗した件は旧DBに残し、次回起動で再試行する
 * - 旧行の削除は、新側への登録成功（upload_endのcommit完了）か、
 *   同名リンクの存在確認が取れてから行う
 * - アップロード途中で落ちた場合は新側にリンクが無いので、再実行で上げ直す。
 *   残ったtmpファイルはリンクID名で孤児になるだけで、再実行を邪魔しない
 * - 登録成功後に落ちた場合は、再実行時の存在確認で移行済みと判定して旧行を消す
 */
public class OldRdsMigration {
	//同名リンクの状態
	private static final int LINK_NONE = 0;
	private static final int LINK_EXISTS = 1;
	private static final int LINK_DELETED = 2;

	public static void start() {
		Map<String, SQLValue>[] link_select;
		try {
			link_select = SQL.new_auto_commit_connection().select_execute("SELECT `ID`, `BUCKET`, `NAME`, `FILE` FROM `OldDataServer`.`DATA`;", new Object[] {});
		} catch (Exception ex) {
			//移管完了後に旧DBが消えていても通常起動を止めない
			Main.logger.print(SeverityLevel.Error, "[ MIGRATION ] 旧RDSのデータ取得に失敗しました。移行は行いません");
			ex.printStackTrace();
			return;
		}

		int migrated_count = 0;
		int already_count = 0;
		int missing_count = 0;
		int failed_count = 0;

		for (Map<String, SQLValue> row : link_select) {
			try {
				int result = migrate_one(row);
				if (result == 0) migrated_count += 1;
				if (result == 1) already_count += 1;
				if (result == 2) missing_count += 1;
			} catch (Exception ex) {
				//失敗した件は旧DBに残る。次回起動で再試行する
				failed_count += 1;
				Main.logger.print(SeverityLevel.Error, "[ MIGRATION ] バケット<" + row.get("BUCKET").as_string() + "> 名<" + row.get("NAME").as_string() + "> の移行に失敗しました。旧データは残します");
				ex.printStackTrace();
			}
		}

		Main.logger.print(SeverityLevel.Informational, "[ MIGRATION ] 移行完了: 移行" + migrated_count + "件、移行済み" + already_count + "件、実ファイル無し" + missing_count + "件、失敗" + failed_count + "件");
	}

	/**
	 * 1件移行する
	 *
	 * @return 0=移行した、1=移行済みだった、2=実ファイルが無い
	 */
	private static int migrate_one(Map<String, SQLValue> row) throws Exception {
		long old_id = long_value(row.get("ID"));
		String bucket = row.get("BUCKET").as_string();
		String name = row.get("NAME").as_string();
		long file_id = long_value(row.get("FILE"));

		Main.logger.print(SeverityLevel.Informational, "[ MIGRATION ] バケット<" + bucket + "> 名<" + name + "> ファイルID<" + file_id + ">");

		//再実行時: 同名が新側に既にあれば移行済みとして旧行を消す
		int link_state = link_state(bucket, name);
		if (link_state == LINK_EXISTS) {
			delete_old(old_id);
			Main.logger.print(SeverityLevel.Ok, "[ MIGRATION ] 移行済みのため旧データを削除しました");
			return 1;
		}
		if (link_state == LINK_DELETED) {
			//削除予定リンクが名前を塞いでいる。ワーカーの物理削除後に再実行で移行する
			throw new IllegalStateException("同名の削除予定リンクが存在します");
		}

		Path file_path = Path.of("/mnt/DATA/OLDRDS/").resolve(String.valueOf(file_id));
		if (Files.exists(file_path) == false) {
			//旧行は残す。再実行でも同じ結果になるので、ログで分かるようにする
			Main.logger.print(SeverityLevel.Error, "[ MIGRATION ] 実ファイルがないのでスキップします。旧データは残します");
			return 2;
		}

		//旧RDSは全データがpublicだった
		UUID upload_id = Filer.upload_prepare(bucket, name, true);
		try {
			try (FileInputStream fis = new FileInputStream(file_path.toFile())) {
				byte[] buffer = new byte[8192];
				int rl;
				while ((rl = fis.read(buffer)) != -1) {
					Filer.upload_add(upload_id, Arrays.copyOf(buffer, rl));
				}
			}
			//ここで新側への登録がcommitされる。旧行削除はこの後
			Filer.upload_end(upload_id);
		} catch (Exception ex) {
			//セッションとtmpファイルを掃除してから失敗を伝える
			Filer.upload_cancel(upload_id);
			//並行アップロードで同名が入っていた場合は移行済みとして扱う
			if (link_state(bucket, name) == LINK_EXISTS) {
				delete_old(old_id);
				Main.logger.print(SeverityLevel.Ok, "[ MIGRATION ] 移行済みのため旧データを削除しました");
				return 1;
			}
			throw ex;
		}

		register_bucket(bucket);
		delete_old(old_id);
		Main.logger.print(SeverityLevel.Ok, "[ MIGRATION ] アップロードしました");
		return 0;
	}

	/**
	 * 新側に同名リンクが有るか調べる
	 */
	private static int link_state(String bucket, String name) throws Exception {
		Map<String, SQLValue>[] select = SQL.new_auto_commit_connection().select_execute("SELECT l.`IS_DELETED` FROM `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`ID` = l.`BUCKET_ID` WHERE b.`NAME` = ? AND l.`NAME` = ?;", new Object[] { bucket, name });
		if (select.length == 0) return LINK_NONE;
		if (bool_value(select[0].get("IS_DELETED"))) return LINK_DELETED;
		return LINK_EXISTS;
	}

	/**
	 * バケットを登録する（既に有れば何もしない）
	 */
	private static void register_bucket(String bucket) {
		try {
			SQL.new_auto_commit_connection().update_execute("INSERT IGNORE INTO `DATA_BUCKET` (`NAME`) VALUES (?);", new Object[] { bucket });
		} catch (Exception ex) {
			//バケット登録の失敗で移行自体を失敗扱いにしない
			Main.logger.print(SeverityLevel.Error, "[ MIGRATION ] バケット<" + bucket + "> の登録に失敗しました");
			ex.printStackTrace();
		}
	}

	/**
	 * 旧DBの行を消す
	 */
	private static void delete_old(long old_id) throws Exception {
		SQL.new_auto_commit_connection().update_execute("DELETE FROM `OldDataServer`.`DATA` WHERE `ID` = ? LIMIT 1;", new Object[] { old_id });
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

	//BOOLEAN列はBooleanで返ることがあるので、型に依存しない形で読む
	private static boolean bool_value(SQLValue value) {
		Object object = value.as_object();
		if (object instanceof Boolean) return ((Boolean)object).booleanValue();
		if (object instanceof Number) return ((Number)object).longValue() != 0;
		return "1".equals(String.valueOf(object)) || "true".equalsIgnoreCase(String.valueOf(object));
	}
}
