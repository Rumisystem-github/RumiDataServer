package jp.co.rumishistem.rds;

import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Locale;

/**
 * MimeType判定。
 * 先頭バイト列（マジックバイト）を主とし、リンク名の拡張子は補助に使う。
 * 判定できないものは "unknown" を返す（るみ指定、2026-12-16）。
 * 外部ライブラリには依存しない。
 */
public class MimeType {
	public final static String UNKNOWN = "unknown";
	//判定に読む先頭バイト数。tarのustar（257バイト目）やAPNGのacTLまで入る大きさ
	public final static int HEAD_SIZE = 8192;

	/**
	 * 空文字・null・unknownかどうか。配信時のContent-Typeや上書き判定に使う
	 */
	public static boolean is_unknown(String mimetype) {
		if (mimetype == null) return true;
		String value = mimetype.trim();
		return value.equals("") || value.equalsIgnoreCase(UNKNOWN);
	}

	/**
	 * ファイルの先頭を読んで判定する
	 *
	 * @param path 実ファイル
	 * @param name リンク名（拡張子の補助に使う。null可）
	 */
	public static String detect(Path path, String name) throws IOException {
		byte[] head = new byte[HEAD_SIZE];
		int head_length = 0;
		FileInputStream fis = new FileInputStream(path.toFile());
		try {
			int rl;
			while (head_length < HEAD_SIZE && (rl = fis.read(head, head_length, HEAD_SIZE - head_length)) != -1) {
				head_length += rl;
			}
		} finally {
			fis.close();
		}
		return detect(head, head_length, name);
	}

	/**
	 * 先頭バイト列から判定する
	 *
	 * @param head 先頭バイト列
	 * @param head_length 有効な長さ
	 * @param name リンク名（拡張子の補助に使う。null可）
	 */
	public static String detect(byte[] head, int head_length, String name) {
		if (head == null || head_length <= 0) return UNKNOWN;
		if (head_length > head.length) head_length = head.length;
		String extension = extension_of(name);

		//画像
		if (starts_with(head, head_length, new int[] { 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A })) {
			//APNGはIDATより前にacTLチャンクがある
			int actl = index_of_ascii(head, head_length, "acTL");
			int idat = index_of_ascii(head, head_length, "IDAT");
			if (actl != -1 && (idat == -1 || actl < idat)) return "image/apng";
			return "image/png";
		}
		if (starts_with(head, head_length, new int[] { 0xFF, 0xD8, 0xFF })) return "image/jpeg";
		if (starts_with_ascii(head, head_length, "GIF87a") || starts_with_ascii(head, head_length, "GIF89a")) return "image/gif";
		//BMPは予約領域（6〜9バイト目）が0
		if (starts_with_ascii(head, head_length, "BM") && head_length >= 10
			&& head[6] == 0 && head[7] == 0 && head[8] == 0 && head[9] == 0) return "image/bmp";
		if (starts_with(head, head_length, new int[] { 'I', 'I', 0x2A, 0x00 }) || starts_with(head, head_length, new int[] { 'M', 'M', 0x00, 0x2A })) return "image/tiff";
		if (starts_with(head, head_length, new int[] { 0x00, 0x00, 0x01, 0x00 })) return "image/x-icon";
		if (starts_with(head, head_length, new int[] { 0x00, 0x00, 0x02, 0x00 })) return "image/x-icon";
		if (starts_with(head, head_length, new int[] { 0xFF, 0x0A })) return "image/jxl";
		if (starts_with(head, head_length, new int[] { 0x00, 0x00, 0x00, 0x0C, 'J', 'X', 'L', ' ', 0x0D, 0x0A, 0x87, 0x0A })) return "image/jxl";
		if (starts_with(head, head_length, new int[] { 0x00, 0x00, 0x00, 0x0C, 'j', 'P', ' ', ' ' })) return "image/jp2";
		if (starts_with_ascii(head, head_length, "qoif")) return "image/qoi";
		if (starts_with_ascii(head, head_length, "8BPS")) return "image/vnd.adobe.photoshop";
		if (starts_with_ascii(head, head_length, "gimp xcf")) return "image/x-xcf";

		//RIFF系（WebP/WAV/AVI）
		if (starts_with_ascii(head, head_length, "RIFF") && head_length >= 12) {
			String form = ascii(head, 8, 4);
			if (form.equals("WEBP")) return "image/webp";
			if (form.equals("WAVE")) return "audio/wav";
			if (form.equals("AVI ")) return "video/x-msvideo";
		}
		if (starts_with_ascii(head, head_length, "FORM") && head_length >= 12) {
			String form = ascii(head, 8, 4);
			if (form.equals("AIFF") || form.equals("AIFC")) return "audio/aiff";
		}

		//ISO BMFF（MP4/AVIF/HEIC等）。ftypのメジャーブランドで分ける
		if (head_length >= 12 && ascii(head, 4, 4).equals("ftyp")) {
			String brand = ascii(head, 8, 4);
			if (brand.equals("avif") || brand.equals("avis")) return "image/avif";
			if (brand.equals("heic") || brand.equals("heix") || brand.equals("hevc") || brand.equals("mif1") || brand.equals("msf1")) return "image/heic";
			if (brand.startsWith("M4A") || brand.startsWith("M4B")) return "audio/mp4";
			if (brand.startsWith("M4V")) return "video/mp4";
			if (brand.equals("qt  ")) return "video/quicktime";
			if (brand.startsWith("3gp") || brand.startsWith("3g2")) return "video/3gpp";
			return "video/mp4";
		}

		//Matroska/WebM（EBMLのDocTypeで分ける）
		if (starts_with(head, head_length, new int[] { 0x1A, 0x45, 0xDF, 0xA3 })) {
			if (index_of_ascii(head, head_length, "webm") != -1) return "video/webm";
			if (index_of_ascii(head, head_length, "matroska") != -1) return "video/x-matroska";
			if (extension.equals("webm")) return "video/webm";
			return "video/x-matroska";
		}

		//音声・動画
		if (starts_with_ascii(head, head_length, "ID3")) return "audio/mpeg";
		if (head_length >= 3 && (head[0] & 0xFF) == 0xFF && (head[1] & 0xE0) == 0xE0) {
			int layer = (head[1] >> 1) & 0x03;
			int bitrate_index = (head[2] >> 4) & 0x0F;
			//ADTS（AAC）はlayerビットが00
			if (layer == 0) return "audio/aac";
			if (bitrate_index != 0x0F) return "audio/mpeg";
		}
		if (starts_with_ascii(head, head_length, "fLaC")) return "audio/flac";
		if (starts_with_ascii(head, head_length, "OggS")) {
			if (index_of_ascii(head, head_length, "OpusHead") != -1) return "audio/opus";
			if (index_of_ascii(head, head_length, "theora") != -1) return "video/ogg";
			if (index_of_ascii(head, head_length, "vorbis") != -1) return "audio/ogg";
			if (extension.equals("ogv")) return "video/ogg";
			return "audio/ogg";
		}
		if (starts_with_ascii(head, head_length, "MThd")) return "audio/midi";
		if (starts_with_ascii(head, head_length, "#!AMR")) return "audio/amr";
		if (starts_with_ascii(head, head_length, ".snd")) return "audio/basic";
		if (starts_with_ascii(head, head_length, "FLV")) return "video/x-flv";
		if (starts_with(head, head_length, new int[] { 0x00, 0x00, 0x01, 0xBA })) return "video/mpeg";
		//MPEG-TSは188バイトごとに同期バイト0x47が立つ
		if (head_length > 376 && head[0] == 0x47 && head[188] == 0x47 && head[376] == 0x47) return "video/mp2t";

		//文書・アーカイブ・圧縮
		if (starts_with_ascii(head, head_length, "%PDF-")) return "application/pdf";
		if (starts_with_ascii(head, head_length, "%!PS")) return "application/postscript";
		if (starts_with_ascii(head, head_length, "{\\rtf")) return "application/rtf";
		if (starts_with(head, head_length, new int[] { 'P', 'K', 0x03, 0x04 })
			|| starts_with(head, head_length, new int[] { 'P', 'K', 0x05, 0x06 })
			|| starts_with(head, head_length, new int[] { 'P', 'K', 0x07, 0x08 })) {
			//ZIP系は拡張子で分ける（EPUBは先頭付近にmimetype文字列が入る）
			if (index_of_ascii(head, head_length, "application/epub+zip") != -1) return "application/epub+zip";
			String zip_type = zip_extension_type(extension);
			if (zip_type != null) return zip_type;
			return "application/zip";
		}
		if (starts_with(head, head_length, new int[] { 0x1F, 0x8B })) return "application/gzip";
		if (starts_with(head, head_length, new int[] { 0x28, 0xB5, 0x2F, 0xFD })) return "application/zstd";
		//zstdのスキップ可能フレーム
		if (head_length >= 4 && (head[0] & 0xF0) == 0x50 && (head[1] & 0xFF) == 0x2A && (head[2] & 0xFF) == 0x4D && (head[3] & 0xFF) == 0x18) return "application/zstd";
		if (starts_with(head, head_length, new int[] { 0xFD, '7', 'z', 'X', 'Z', 0x00 })) return "application/x-xz";
		if (starts_with_ascii(head, head_length, "BZh")) return "application/x-bzip2";
		if (starts_with(head, head_length, new int[] { '7', 'z', 0xBC, 0xAF, 0x27, 0x1C })) return "application/x-7z-compressed";
		if (starts_with(head, head_length, new int[] { 'R', 'a', 'r', '!', 0x1A, 0x07 })) return "application/vnd.rar";
		if (head_length >= 265 && ascii(head, 257, 5).equals("ustar")) return "application/x-tar";
		if (starts_with_ascii(head, head_length, "PAR1")) return "application/vnd.apache.parquet";

		//実行形式・その他バイナリ
		if (starts_with(head, head_length, new int[] { 0x00, 'a', 's', 'm' })) return "application/wasm";
		if (starts_with(head, head_length, new int[] { 0x7F, 'E', 'L', 'F' })) return "application/x-elf";
		if (starts_with_ascii(head, head_length, "MZ")) return "application/x-msdownload";
		if (starts_with(head, head_length, new int[] { 0xCA, 0xFE, 0xBA, 0xBE })) return "application/java-vm";
		if (starts_with_ascii(head, head_length, "SQLite format 3")) return "application/vnd.sqlite3";
		if (starts_with_ascii(head, head_length, "wOFF")) return "font/woff";
		if (starts_with_ascii(head, head_length, "wOF2")) return "font/woff2";
		if (starts_with_ascii(head, head_length, "OTTO")) return "font/otf";
		if (starts_with(head, head_length, new int[] { 0x00, 0x01, 0x00, 0x00 })) return "font/ttf";

		//テキスト系。SVG/HTML/XMLは中身で分け、残りは拡張子補助→text/plain
		if (is_text(head, head_length)) {
			String text = new String(head, 0, head_length, StandardCharsets.UTF_8);
			String trimmed = text.replace("\uFEFF", "").trim().toLowerCase(Locale.ROOT);
			if (trimmed.startsWith("<svg") || (trimmed.startsWith("<?xml") && trimmed.contains("<svg"))) return "image/svg+xml";
			if (trimmed.startsWith("<!doctype html") || trimmed.startsWith("<html")) return "text/html";
			if (trimmed.startsWith("<?xml")) return "application/xml";
			String text_type = text_extension_type(extension);
			if (text_type != null) return text_type;
			return "text/plain";
		}

		//マジックで分からなければ拡張子補助、それも無ければunknown
		String extension_type = extension_type(extension);
		if (extension_type != null) return extension_type;
		return UNKNOWN;
	}

	private static boolean starts_with(byte[] head, int head_length, int[] magic) {
		if (head_length < magic.length) return false;
		for (int i = 0; i < magic.length; i++) {
			if ((head[i] & 0xFF) != magic[i]) return false;
		}
		return true;
	}

	private static boolean starts_with_ascii(byte[] head, int head_length, String magic) {
		if (head_length < magic.length()) return false;
		for (int i = 0; i < magic.length(); i++) {
			if (head[i] != (byte)magic.charAt(i)) return false;
		}
		return true;
	}

	private static String ascii(byte[] head, int offset, int length) {
		StringBuilder builder = new StringBuilder();
		for (int i = 0; i < length; i++) {
			builder.append((char)(head[offset + i] & 0xFF));
		}
		return builder.toString();
	}

	private static int index_of_ascii(byte[] head, int head_length, String needle) {
		int needle_length = needle.length();
		for (int i = 0; i + needle_length <= head_length; i++) {
			boolean match = true;
			for (int j = 0; j < needle_length; j++) {
				if (head[i + j] != (byte)needle.charAt(j)) {
					match = false;
					break;
				}
			}
			if (match) return i;
		}
		return -1;
	}

	//NULや制御文字が無く、UTF-8として読める（末尾の途切れは許す）か、UTF-16のBOM付きならテキスト
	private static boolean is_text(byte[] head, int head_length) {
		if (head_length >= 2 && ((head[0] & 0xFF) == 0xFF && (head[1] & 0xFF) == 0xFE
			|| (head[0] & 0xFF) == 0xFE && (head[1] & 0xFF) == 0xFF)) {
			return true;
		}
		for (int i = 0; i < head_length; i++) {
			int b = head[i] & 0xFF;
			if (b == 0x00) return false;
			if (b < 0x20 && b != '\t' && b != '\r' && b != '\n' && b != '\f') return false;
			if (b == 0x7F) return false;
		}
		CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
			.onMalformedInput(CodingErrorAction.REPORT)
			.onUnmappableCharacter(CodingErrorAction.REPORT);
		try {
			decoder.decode(ByteBuffer.wrap(head, 0, head_length));
			return true;
		} catch (CharacterCodingException ex) {
			//先頭8192バイトで切れたマルチバイト文字の途切れはテキスト扱いにする
			if (head_length >= HEAD_SIZE) {
				try {
					decoder.reset();
					decoder.decode(ByteBuffer.wrap(head, 0, head_length - 3));
					return true;
				} catch (CharacterCodingException ex2) {
					return false;
				}
			}
			return false;
		}
	}

	private static String extension_of(String name) {
		if (name == null) return "";
		int slash = Math.max(name.lastIndexOf('/'), name.lastIndexOf('\\'));
		int dot = name.lastIndexOf('.');
		if (dot <= slash || dot == name.length() - 1) return "";
		return name.substring(dot + 1).toLowerCase(Locale.ROOT);
	}

	//ZIPコンテナ系の拡張子
	private static String zip_extension_type(String extension) {
		switch (extension) {
			case "docx": return "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
			case "xlsx": return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
			case "pptx": return "application/vnd.openxmlformats-officedocument.presentationml.presentation";
			case "odt": return "application/vnd.oasis.opendocument.text";
			case "ods": return "application/vnd.oasis.opendocument.spreadsheet";
			case "odp": return "application/vnd.oasis.opendocument.presentation";
			case "epub": return "application/epub+zip";
			case "jar": return "application/java-archive";
			case "apk": return "application/vnd.android.package-archive";
			case "kra": return "application/x-krita";
			default: return null;
		}
	}

	//テキストと分かった上での拡張子補助
	private static String text_extension_type(String extension) {
		switch (extension) {
			case "html":
			case "htm": return "text/html";
			case "css": return "text/css";
			case "csv": return "text/csv";
			case "md": return "text/markdown";
			case "json": return "application/json";
			case "xml": return "application/xml";
			case "svg": return "image/svg+xml";
			case "js":
			case "mjs": return "text/javascript";
			case "txt":
			case "log": return "text/plain";
			default: return null;
		}
	}

	//マジックで分からなかった場合の拡張子補助
	private static String extension_type(String extension) {
		String text_type = text_extension_type(extension);
		if (text_type != null) return text_type;
		String zip_type = zip_extension_type(extension);
		if (zip_type != null) return zip_type;
		switch (extension) {
			case "png": return "image/png";
			case "jpg":
			case "jpeg": return "image/jpeg";
			case "gif": return "image/gif";
			case "webp": return "image/webp";
			case "avif": return "image/avif";
			case "bmp": return "image/bmp";
			case "ico": return "image/x-icon";
			case "tif":
			case "tiff": return "image/tiff";
			case "mp4":
			case "m4v": return "video/mp4";
			case "mov": return "video/quicktime";
			case "webm": return "video/webm";
			case "mkv": return "video/x-matroska";
			case "avi": return "video/x-msvideo";
			case "mp3": return "audio/mpeg";
			case "flac": return "audio/flac";
			case "ogg":
			case "oga": return "audio/ogg";
			case "opus": return "audio/opus";
			case "wav": return "audio/wav";
			case "m4a": return "audio/mp4";
			case "aac": return "audio/aac";
			case "mid":
			case "midi": return "audio/midi";
			case "pdf": return "application/pdf";
			case "zip": return "application/zip";
			case "gz":
			case "tgz": return "application/gzip";
			case "zst": return "application/zstd";
			case "xz": return "application/x-xz";
			case "bz2": return "application/x-bzip2";
			case "7z": return "application/x-7z-compressed";
			case "rar": return "application/vnd.rar";
			case "tar": return "application/x-tar";
			case "wasm": return "application/wasm";
			case "ttf": return "font/ttf";
			case "otf": return "font/otf";
			case "woff": return "font/woff";
			case "woff2": return "font/woff2";
			default: return null;
		}
	}
}
