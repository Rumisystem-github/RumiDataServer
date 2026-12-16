package jp.co.rumishistem.rds;

import java.io.IOException;
import su.rumishistem.rumi_java_logger.*;
import su.rumishistem.rumi_java_sql.*;
import su.rumishistem.rumi_java_sql.Migration.*;
import su.rumishistem.rumi_java_sql.Migration.Type.*;
import su.rumishistem.rumi_java_sql.Migration.Type.MigrationCreateTableType.*;

public class Main {
	public static RumiJavaLogger logger;

	public static void main(String[] args) throws IOException {
		logger = new RumiJavaLogger();
		logger.hijack_std(SeverityLevel.Debug);

		Config.load();

		SQL.connect(
			Config.SQL.Host,
			String.valueOf(Config.SQL.Port),
			Config.SQL.DB,
			Config.SQL.User,
			Config.SQL.Password
		);

		sql_migration();

		Filer.start();
	}

	private static void sql_migration() {
		//V1
		SQLMigrationer.add(
			//ファイル
			new MigrationCreateTable(
				"DATA_FILE",
				new Column[]{
					new Column("ID", "ファイルID", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.PrimaryKey),

					new Column("COMPRESS", "圧縮モード", new ColumnType(ColumnType.Name.TinyInt), ColumnConstraints.None),

					new Column("MIMETYPE", "ファイルタイプ(MimeType)", new ColumnType(ColumnType.Name.Varchar, 127), ColumnConstraints.None),
					new Column("SIZE", "ファイルサイズ", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.None),

					new Column("HASH", "ハッシュ値(BLAKE3)", new ColumnType(ColumnType.Name.Binary, 32), ColumnConstraints.None)
				},
				new UniqueColumn[] {
					new UniqueColumn("uq_data_file_hash", new String[] { "HASH" })
				}
			),

			//リンク
			new MigrationCreateTable(
				"DATA_LINK",
				new Column[]{
					new Column("ID", "リンクID", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.PrimaryKey),
					new Column("FILE", "ファイルID", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.None),

					new Column("BUCKET", "バケット名", new ColumnType(ColumnType.Name.Varchar, 10), ColumnConstraints.None),
					new Column("NAME", "リンク名前", new ColumnType(ColumnType.Name.Varchar, 256), ColumnConstraints.None),
				},
				new ReferenceColumn[] {
					new ReferenceColumn("FILE", "DATA_FILE", "ID")
				},
				new UniqueColumn[] {
					new UniqueColumn("uq_data_link_name", new String[] { "BUCKET", "NAME" })
				}
			)
		);

		//V2
		SQLMigrationer.add(
			//リンクの処理中である！
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD COLUMN `IS_PROCESSED` BOOLEAN NOT NULL DEFAULT FALSE COMMENT '処理済み' AFTER `FILE`;")
		);

		//V3
		SQLMigrationer.add(
			//NULL許可
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` MODIFY `FILE` BIGINT NULL COMMENT 'ファイルID';")
		);

		//V4
		SQLMigrationer.add(
			//削除済み
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD COLUMN `IS_DELETED` BOOLEAN NOT NULL DEFAULT FALSE COMMENT '削除済み' AFTER `IS_PROCESSED`;")
		);

		try {
			SQLMigrationer.migration("DATA");
		} catch (Exception ex) {
			ex.printStackTrace();
			System.exit(1);
		}
	}
}
