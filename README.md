# RumiDataServer

## 公開配信（GetServer）とNGINX

GetServerをNGINXのリバースプロキシ後ろに置く場合、接続元IPが全てNGINX（127.0.0.1等）に見え、IPごとの同時接続上限が全体の上限になってしまう。Forwardedヘッダー（RFC 7239）で実クライアントIPを渡し、RDS側で信用する設定にすること。

Config.ini:

```ini
[GET]
HOST="127.0.0.1"
PORT=9001
TRUST_FORWARDED=true
TRUSTED_PROXY="127.0.0.1,::1"
```

- `TRUST_FORWARDED`: 既定 `false`。`true` のときだけForwarded / X-Forwarded-Forを見る
- `TRUSTED_PROXY`: Forwardedを信用する接続元プロキシのIP（カンマ区切り）。既定はループバックのみ。NGINXが別ホストならそのIPを書く。ここに一致しない接続元からのForwardedは偽装として無視する

NGINX側:

```nginx
location / {
	proxy_pass http://127.0.0.1:9001;
	proxy_set_header Forwarded "for=$remote_addr;proto=$scheme;host=$host";
	proxy_set_header X-Forwarded-For $remote_addr;
	proxy_buffering off;
}
```

`proxy_buffering off` を付けないとNGINXが応答を溜め込んでしまい、同一ファイル5クライアントずつのローテーション配信が効かなくなる。
