package jp.co.rumishistem.rds;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;

public class Config {
	public static class Dir {
		public static Path Tmp;
		public static Path Data;
	}

	public static class SQL {
		public static String Host;
		public static int Port;
		public static String DB;
		public static String User;
		public static String Password;
	}

	public static class S3 {
		public static String Host = "0.0.0.0";
		public static int Port = 9000;
		public static String Domain = "";
	}

	public static class Redis {
		public static String Host;
		public static int Port;
		public static String Password;
		public static int DB;
	}

	public static void load() throws IOException {
		HashMap<String, Object> config = new HashMap<>();

		Path path = Path.of("./Config.ini");
		BufferedReader br = Files.newBufferedReader(path);

		try {
			String field = null;
			String line;
			while ((line = br.readLine()) != null) {
				if (line.equals("")) continue;
				if (line.startsWith("#") || line.startsWith(";")) continue;

				if (line.startsWith("[") && line.endsWith("]")) {
					field = line.substring(1, line.length() - 1);
				} else {
					int index = line.indexOf('=');
					if (index < 0) continue;
					String key = field + "." + line.substring(0, index);
					String value = line.substring(index + 1);

					if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
						config.put(key, value.substring(1, value.length() - 1));
					} else if (value.equals("true") || value.equals("false")) {
						config.put(key, value.equals("true"));
					} else {
						config.put(key, Integer.parseInt(value));
					}
				}
			}
		} finally {
			br.close();
		}

		Dir.Tmp = Path.of((String)config.get("DIR.TMP"));
		Dir.Data = Path.of((String)config.get("DIR.DATA"));

		SQL.Host = (String)config.get("SQL.HOST");
		SQL.Port = (int)config.get("SQL.PORT");
		SQL.DB = (String)config.get("SQL.DB");
		SQL.User = (String)config.get("SQL.USER");
		SQL.Password = (String)config.get("SQL.PASS");

		//S3は任意設定。無ければ既定値（0.0.0.0:9000、path-styleのみ）
		if (config.get("S3.HOST") != null) S3.Host = (String)config.get("S3.HOST");
		if (config.get("S3.PORT") != null) S3.Port = (int)config.get("S3.PORT");
		if (config.get("S3.DOMAIN") != null) S3.Domain = (String)config.get("S3.DOMAIN");

		Redis.Host = (String)config.get("REDIS.HOST");
		Redis.Port = (int)config.get("REDIS.PORT");
		Redis.Password = (String)config.get("REDIS.PASS");
		Redis.DB = (int)config.get("REDIS.DB");
	}
}