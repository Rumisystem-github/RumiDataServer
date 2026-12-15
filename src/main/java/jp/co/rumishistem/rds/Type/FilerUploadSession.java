package jp.co.rumishistem.rds.Type;

import java.io.*;
import java.nio.file.*;
import jp.co.rumishistem.libjrumiserver.SnowFlake;
import jp.co.rumishistem.rds.Config;

public class FilerUploadSession {
	public final long link_id;
	public final String bucket;
	public final String name;

	private FileOutputStream fos;

	/**
	 * アップロードセッション
	 */
	public FilerUploadSession(String bucket, String name) throws IOException {
		this.bucket = bucket;
		this.name = name;

		this.link_id = SnowFlake.gen();

		final Path path = Config.Dir.Tmp.resolve( String.valueOf(link_id) );

		Files.createFile(path);

		fos = new FileOutputStream(path.toFile());
	}

	/**
	 * 書き込み
	 */
	public void write(byte[] data) throws IOException {
		fos.write(data);
		fos.flush();
	}

	/**
	 * 終了
	 */
	public void end() throws IOException {
		fos.close();
	}
}
