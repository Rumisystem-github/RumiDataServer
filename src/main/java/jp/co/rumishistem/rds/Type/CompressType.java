package jp.co.rumishistem.rds.Type;

public enum CompressType {
	None(0),
	Zstd(1)
	;

	public final int v;

	private CompressType(int v) {
		this.v = v;
	}

	public static CompressType from_value(int v) {
		for (CompressType t : values()) {
			if (t.v == v) return t;
		}

		throw new IllegalArgumentException("知らない値が来た: " + v);
	}
}
