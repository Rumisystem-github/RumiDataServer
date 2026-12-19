package jp.co.rumishistem.rds;

import java.io.IOException;
import su.rumishistem.rumi_java_logger.*;
import su.rumishistem.rumi_java_sql.*;
import su.rumishistem.rumi_java_sql.Migration.*;
import su.rumishistem.rumi_java_sql.Migration.Type.*;
import su.rumishistem.rumi_java_sql.Migration.Type.MigrationCreateTableType.*;
import jp.co.rumishistem.rds.S3.S3Server;
import jp.co.rumishistem.rds.S3.S3User;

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

		//S3ユーザー管理コマンド
		if (args.length > 0 && args[0].equals("s3user")) {
			try {
				S3User.command(args);
			} catch (Exception ex) {
				ex.printStackTrace();
				System.exit(1);
			}
			System.exit(0);
		}

		Filer.start();

		//TODO:移管完了後に消す。旧RDSからの移行を裏で回す
		// new Thread(new Runnable() {
		// 	@Override
		// 	public void run() {
		// 		OldRdsMigration.start();
		// 	}
		// }).start();

		//S3互換サーバー
		new Thread(new Runnable() {
			@Override
			public void run() {
				S3Server.start();
			}
		}).start();

		//公開配信サーバー
		new Thread(new Runnable() {
			@Override
			public void run() {
				GetServer.start();
			}
		}).start();

		//RDSCPサーバー（RNTP上、LAN内専用）
		new Thread(new Runnable() {
			@Override
			public void run() {
				RDSCP.start();
			}
		}).start();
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

		//V5
		SQLMigrationer.add(
			//S3ユーザー。シークレットはSigV4の鍵導出に必要なため平文保持
			new MigrationCreateTable(
				"DATA_S3_USER",
				new Column[]{
					new Column("ID", "ユーザーID", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.PrimaryKey),
					new Column("NAME", "名前", new ColumnType(ColumnType.Name.Varchar, 64), ColumnConstraints.None),
					new Column("ACCESS_KEY", "アクセスキーID", new ColumnType(ColumnType.Name.Varchar, 64), ColumnConstraints.None),
					new Column("SECRET_KEY", "シークレットアクセスキー", new ColumnType(ColumnType.Name.Varchar, 128), ColumnConstraints.None),
					new Column("IS_ENABLED", "有効か", new ColumnType(ColumnType.Name.Boolean), ColumnConstraints.None)
				},
				new UniqueColumn[] {
					new UniqueColumn("uq_data_s3_user_access_key", new String[] { "ACCESS_KEY" })
				}
			)
		);

		//V6
		SQLMigrationer.add(
			//S3バケット登録。オブジェクトが無くてもバケットとして存在できるようにする
			new MigrationCreateTable(
				"DATA_BUCKET",
				new Column[]{
					new Column("ID", "バケットID", new ColumnType(ColumnType.Name.BigInt), ColumnConstraints.PrimaryKey),
					new Column("NAME", "バケット名", new ColumnType(ColumnType.Name.Varchar, 10), ColumnConstraints.None)
				},
				new UniqueColumn[] {
					new UniqueColumn("uq_data_bucket_name", new String[] { "NAME" })
				}
			)
		);

		//V7
		SQLMigrationer.add(
			//S3のオブジェクトメタデータ（MisskeyがCache-Control等を付ける）
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD COLUMN `CONTENT_TYPE` VARCHAR(127) NULL COMMENT 'Content-Type', ADD COLUMN `CACHE_CONTROL` VARCHAR(255) NULL COMMENT 'Cache-Control', ADD COLUMN `CONTENT_DISPOSITION` VARCHAR(255) NULL COMMENT 'Content-Disposition', ADD COLUMN `CONTENT_ENCODING` VARCHAR(64) NULL COMMENT 'Content-Encoding';")
		);

		//V8
		SQLMigrationer.add(
			//リンクの公開フラグ。公開配信（GetServer）がこのフラグを見て行う
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD COLUMN `IS_PUBLIC` BOOLEAN NOT NULL DEFAULT FALSE COMMENT '公開' AFTER `IS_DELETED`;")
		);

		//V9
		SQLMigrationer.add(
			//バケット名をS3の上限63文字まで広げ（rumimisskeyが11文字で入らなかった）、
			//リンクのバケットをバケットテーブルへの外部キーにする。既存のバケット値を先に登録する
			//両テーブルともutf8mb4_binなので照合順序はそのまま合う
			new MigrationSQLSCript("INSERT IGNORE INTO `DATA_BUCKET` (`NAME`) SELECT DISTINCT `BUCKET` FROM `DATA_LINK`;"),
			new MigrationSQLSCript("ALTER TABLE `DATA_BUCKET` MODIFY `NAME` VARCHAR(63) NOT NULL COMMENT 'バケット名';"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` MODIFY `BUCKET` VARCHAR(63) NOT NULL COMMENT 'バケット名';"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD CONSTRAINT `fk_data_link_bucket` FOREIGN KEY (`BUCKET`) REFERENCES `DATA_BUCKET` (`NAME`);")
		);

		//V10
		SQLMigrationer.add(
			//圧縮処理済みフラグ（小さくならず破棄した場合も含む）。
			//COMPRESS列は実体の形式（0=None、1=Zstd）、こちらは処理済みかどうか。
			//これが無いと圧縮しても小さくならないテキストを起動のたびに再試行してしまう
			new MigrationSQLSCript("ALTER TABLE `DATA_FILE` ADD COLUMN `IS_COMPRESSED` BOOLEAN NOT NULL DEFAULT FALSE COMMENT '圧縮済み' AFTER `COMPRESS`;"),
			new MigrationSQLSCript("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = TRUE WHERE `COMPRESS` != 0;")
		);

		//V11
		SQLMigrationer.add(
			//可逆画像のAVIF可逆圧縮（COMPRESS=4）を追加したため、以前「可逆だから対象外」として
			//処理済みにしたWebP可逆等を遡及圧縮の対象へ戻す。アニメーション・アルファ付き非可逆は
			//再試行1回で再び処理済みになる
			new MigrationSQLSCript("UPDATE `DATA_FILE` SET `IS_COMPRESSED` = FALSE WHERE `COMPRESS` = 0 AND `MIMETYPE` IN ('image/png', 'image/webp', 'image/bmp');")
		);

		//V12
		SQLMigrationer.add(
			//正規化: リンクがバケット名文字列を複写していたのを、バケットID参照へ変える。
			//途中で失敗するとバージョンが進まず最初から再実行されるため、各文は再実行可能にする
			new MigrationSQLSCript("ALTER TABLE `DATA_BUCKET` ADD COLUMN IF NOT EXISTS `ID` BIGINT NOT NULL AUTO_INCREMENT FIRST, ADD KEY IF NOT EXISTS `idx_bucket_id` (`ID`), ADD UNIQUE KEY IF NOT EXISTS `uq_data_bucket_name` (`NAME`);"),
			new MigrationSQLSCript("ALTER TABLE `DATA_BUCKET` MODIFY `ID` BIGINT NOT NULL AUTO_INCREMENT, DROP PRIMARY KEY, ADD PRIMARY KEY (`ID`);"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD COLUMN IF NOT EXISTS `BUCKET_ID` BIGINT NULL AFTER `FILE`;"),
			new MigrationSQLSCript("UPDATE `DATA_LINK` l JOIN `DATA_BUCKET` b ON b.`NAME` = l.`BUCKET` SET l.`BUCKET_ID` = b.`ID`;"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` MODIFY `BUCKET_ID` BIGINT NOT NULL COMMENT 'バケットID';"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` DROP FOREIGN KEY IF EXISTS `fk_data_link_bucket`;"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` DROP INDEX IF EXISTS `uq_data_link_name`;"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` DROP COLUMN IF EXISTS `BUCKET`, ADD UNIQUE KEY IF NOT EXISTS `uq_data_link_name` (`BUCKET_ID`, `NAME`);"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` ADD CONSTRAINT `fk_data_link_bucket` FOREIGN KEY (`BUCKET_ID`) REFERENCES `DATA_BUCKET` (`ID`);")
		);

		//V13
		SQLMigrationer.add(
			//正規化: 大半がNULLのS3メタデータ4列を別テーブルへ切り出す
			new MigrationSQLSCript("CREATE TABLE IF NOT EXISTS `DATA_LINK_METADATA` (`LINK_ID` BIGINT NOT NULL COMMENT 'リンクID', `CONTENT_TYPE` VARCHAR(127) NULL COMMENT 'Content-Type', `CACHE_CONTROL` VARCHAR(255) NULL COMMENT 'Cache-Control', `CONTENT_DISPOSITION` VARCHAR(255) NULL COMMENT 'Content-Disposition', `CONTENT_ENCODING` VARCHAR(64) NULL COMMENT 'Content-Encoding', PRIMARY KEY (`LINK_ID`), CONSTRAINT `fk_data_link_metadata_link` FOREIGN KEY (`LINK_ID`) REFERENCES `DATA_LINK` (`ID`) ON DELETE CASCADE);"),
			new MigrationSQLSCript("INSERT IGNORE INTO `DATA_LINK_METADATA` (`LINK_ID`, `CONTENT_TYPE`, `CACHE_CONTROL`, `CONTENT_DISPOSITION`, `CONTENT_ENCODING`) SELECT `ID`, `CONTENT_TYPE`, `CACHE_CONTROL`, `CONTENT_DISPOSITION`, `CONTENT_ENCODING` FROM `DATA_LINK` WHERE `CONTENT_TYPE` IS NOT NULL OR `CACHE_CONTROL` IS NOT NULL OR `CONTENT_DISPOSITION` IS NOT NULL OR `CONTENT_ENCODING` IS NOT NULL;"),
			new MigrationSQLSCript("ALTER TABLE `DATA_LINK` DROP COLUMN IF EXISTS `CONTENT_TYPE`, DROP COLUMN IF EXISTS `CACHE_CONTROL`, DROP COLUMN IF EXISTS `CONTENT_DISPOSITION`, DROP COLUMN IF EXISTS `CONTENT_ENCODING`;")
		);

		try {
			SQLMigrationer.migration("DATA");
		} catch (Exception ex) {
			ex.printStackTrace();
			System.exit(1);
		}
	}
}
