package jp.co.rumishistem.rds.S3;

import java.security.SecureRandom;
import java.util.Map;

import jp.co.rumishistem.libjrumiserver.SnowFlake;
import su.rumishistem.rumi_java_sql.SQL;
import su.rumishistem.rumi_java_sql.SQLC;
import su.rumishistem.rumi_java_sql.SQLValue;

/**
 * S3ユーザーの管理。Mainの引数 s3user から呼ぶ。
 * シークレットはSigV4の鍵導出に必要なため平文で保持する。
 */
public class S3User {
	private final static String ACCESS_CHAR = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
	private final static String SECRET_CHAR = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789/+";

	public static void command(String[] args) throws Exception {
		if (args.length >= 2 && args[1].equals("add")) {
			String name = "user";
			if (args.length >= 3) name = args[2];
			add(name);
			return;
		}
		if (args.length >= 2 && args[1].equals("list")) {
			list();
			return;
		}
		if (args.length >= 3 && (args[1].equals("enable") || args[1].equals("disable"))) {
			set_enabled(args[2], args[1].equals("enable"));
			return;
		}
		System.out.println("使い方: s3user add [名前] / s3user list / s3user enable <アクセスキー> / s3user disable <アクセスキー>");
	}

	private static void add(String name) throws Exception {
		SecureRandom random = new SecureRandom();
		String access_key = random_text(random, ACCESS_CHAR, 20);
		String secret_key = random_text(random, SECRET_CHAR, 40);

		SQLC sql = SQL.new_connection();
		try {
			sql.update_execute(
				"INSERT INTO `DATA_S3_USER` (`ID`, `NAME`, `ACCESS_KEY`, `SECRET_KEY`, `IS_ENABLED`) VALUES (?, ?, ?, ?, 1);",
				new Object[] { SnowFlake.gen(), name, access_key, secret_key }
			);
			sql.commit();
		} finally {
			sql.close();
		}

		System.out.println("S3ユーザーを作成しました");
		System.out.println("名前: " + name);
		System.out.println("アクセスキーID: " + access_key);
		System.out.println("シークレットアクセスキー: " + secret_key);
	}

	private static void list() throws Exception {
		SQLC sql = SQL.new_connection();
		try {
			Map<String, SQLValue>[] select = sql.select_execute(
				"SELECT `NAME`, `ACCESS_KEY`, `IS_ENABLED` FROM `DATA_S3_USER` ORDER BY `NAME` ASC;",
				new Object[0]
			);
			for (Map<String, SQLValue> row : select) {
				Object enabled = row.get("IS_ENABLED").as_object();
				boolean is_enabled = false;
				if (enabled instanceof Boolean) is_enabled = ((Boolean)enabled).booleanValue();
				if (enabled instanceof Number) is_enabled = ((Number)enabled).longValue() != 0;
				System.out.println(row.get("NAME").as_string() + "\t" + row.get("ACCESS_KEY").as_string() + "\t" + is_enabled);
			}
		} finally {
			sql.close();
		}
	}

	private static void set_enabled(String access_key, boolean enabled) throws Exception {
		int value = 0;
		if (enabled) value = 1;
		SQLC sql = SQL.new_connection();
		try {
			sql.update_execute(
				"UPDATE `DATA_S3_USER` SET `IS_ENABLED` = ? WHERE `ACCESS_KEY` = ?;",
				new Object[] { value, access_key }
			);
			sql.commit();
		} finally {
			sql.close();
		}
		System.out.println(access_key + " を " + enabled + " にしました");
	}

	private static String random_text(SecureRandom random, String char_list, int length) {
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < length; i++) {
			sb.append(char_list.charAt(random.nextInt(char_list.length())));
		}
		return sb.toString();
	}
}
