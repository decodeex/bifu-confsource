# funding 接入配置中心

以 dev 环境为例，将 funding 的旧 ConfigMap YAML 迁移到配置中心。保存草稿前准备好平台变量。发布前确认 funding Pod 已注入模板引用的全部环境变量。

配置中心保存草稿时会拒绝旧的 `ref+awsssm://` 和 `ref+envsubst://` 写法。SSM 继续存放凭据，由部署侧注入 Pod 环境变量。配置中心在发布时用变量表渲染 `{{ VAR }}`，funding 加载配置时用 Pod 环境变量展开 `${VAR}`。 [SDK 占位符规则](接入指南_配置中心SDK.md#41-两种占位符)

## 配置中心变量

在 dev 实例的「变量」页核对以下五项。沿用 dev 部署的实际值，取值来源为对应环境的 Helm values 或现有 funding Pod。

| 变量名 | 值 |
|---|---|
| `DB_RW_HOST` | MySQL 写库主机名，模板已附加 `:3306` |
| `REDIS_HOST` | Redis 主机名，模板已附加 `:6379` |
| `REDIS_AUTH_HOST` | Auth Redis 主机名，模板已附加 `:6379` |
| `KAFKA_BROKERS` | 业务 Kafka broker 列表 |
| `RISK_CONTROL_KAFKA_BROKERS` | 风控 Kafka broker 列表 |

Kafka 变量使用逗号分隔的 `host:port`，例如 `broker-a:9092,broker-b:9092`。模板里的方括号会让每个地址渲染成单独的 YAML 列表项。

## Pod 环境变量

### funding YAML 引用的变量

| 变量名 | 值的来源 |
|---|---|
| `SVC_HTTP_PORT` | funding 当前的 HTTP 监听端口 |
| `SVC_GRPC_PORT` | funding 当前的 gRPC 监听端口 |
| `Env` | 当前部署的环境标识，保留变量名大小写 |
| `RELEASE_BRANCH` | 当前部署的 Kafka 后缀。无后缀时显式设为空字符串 |
| `DECODEEX_AURORA_RDS_USERNAME` | SSM `/decodeex/dev/aurora-rds/username` |
| `DECODEEX_AURORA_RDS_PASSWORD` | SSM `/decodeex/dev/aurora-rds/password` |
| `FUNDING_FLAME_API_KEY` | 对应 `data.flame.api_key` |
| `FUNDING_FLAME_SECRET` | 对应 `data.flame.secret` |
| `FUNDING_RISK_CLIENT_SECRET` | 对应 `data.risk.client_secret` |
| `FUNDING_APPSFLYER_S2S_TOKEN` | 对应 `data.appsflyer.s2s_token` |
| `FUNDING_LARK_TRANSFER_WARNING_BOT_URL` | 对应 `data.lark.transfer_warning_bot_url` |
| `FUNDING_LARK_SYS_ACCOUNT_RECONCILE_BOT_URL` | 对应 `data.lark.sys_account_reconcile_bot_url` |
| `FUNDING_CHAIN_UP_PRIVATE` | 对应 `data.chain_up.private` |
| `FUNDING_CHAIN_UP_SIGN_PRIVATE` | 对应 `data.chain_up.sign_private` |

数据库凭据和 `FUNDING_*` 变量从部署侧的密钥管理注入。表里的凭据变量名是模板约定，已有注入名称时可以同步调整 YAML。原配置中已暴露的私钥、Token 和 webhook 若仍有效，先轮换，再注入新值。

### 首次接入 etcd 的变量

| 变量名 | 值 |
|---|---|
| `CONFIG_SOURCE` | `etcd`，首次发布成功后在部署侧启用 |
| `CONFIG_SERVICE` | 配置中心登记的服务名。登记名为 funding 时填 `funding` |
| `CONFIG_ETCD_ENDPOINTS` | dev 实例的 etcd 地址，多个地址用逗号分隔 |
| `CONFIG_ETCD_USERNAME` / `CONFIG_ETCD_PASSWORD` | etcd 只读账号，密码从 Secret 注入 |
| `CONFIG_SNAPSHOT_DIR` | 可选，默认 `/var/lib/confsource` |
| `CONFIG_STRICT_ENV` | 保持默认严格模式，缺少任一引用变量时拒绝该版本 |

etcd 账号须能读取配置和元数据。 [SDK 部署说明](接入指南_配置中心SDK.md#6-部署给-sre)

## funding 配置模板

填写平台变量后，将以下 YAML 作为 funding 草稿保存。

```yaml
server:
  http:
    network: tcp
    addr: "0.0.0.0:${SVC_HTTP_PORT}"
    timeout: 30s
  grpc:
    network: tcp
    addr: "0.0.0.0:${SVC_GRPC_PORT}"
    timeout: 30s
  env: "${Env}"
data:
  database:
    driver: mysql
    source: "${DECODEEX_AURORA_RDS_USERNAME}:${DECODEEX_AURORA_RDS_PASSWORD}@tcp({{ DB_RW_HOST }}:3306)/payment?parseTime=true"
    max_open_conn: 30
    max_idle_conn: 10
  redis:
    network: tcp
    addr: "{{ REDIS_HOST }}:6379"
    password: ""
    db: 0
    dial_timeout: 10s
    read_timeout: 0.2s
    write_timeout: 0.2s
    pool_size: 30
    max_idle_conn: 15
    min_idle_conn: 5
  auth_redis:
    network: tcp
    addr: "{{ REDIS_AUTH_HOST }}:6379"
    password: ""
    db: 0
    dial_timeout: 3s
    read_timeout: 0.2s
    write_timeout: 0.2s
  user:
    endpoint: user:9000
    timeout: 120s
  flame:
    base_url: http://flame-gateway-mm-nlb-18f86e23d7c85f94.elb.ap-southeast-1.amazonaws.com:8001
    api_key: "${FUNDING_FLAME_API_KEY}"
    secret: "${FUNDING_FLAME_SECRET}"
    contract_enabled: "true"
  polymarket:
    endpoint: polymarket-api-polymarket-indexer.polymarket-indexer.svc.cluster.local:9000
    timeout: 60s
  xishi:
    endpoint: xishi.xishi.svc.cluster.local:9050
    timeout: 5s
  risk:
    base_url: http://risk-gateway.bifu-risk-dev.svc.cluster.local:80
    client_id: TYC4XpcIMr6w5bULMH8u
    client_secret: "${FUNDING_RISK_CLIENT_SECRET}"
    public_key: MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAErG3Oyvqjf+SKJ5OSLN5Y9vjIL5eLqui/kyLuFo6AvT+CTpjcfK1r+LpFxI0IX968nsk13KhJd62Opx3MHYKW5A==
    kafka_addr: [{{ RISK_CONTROL_KAFKA_BROKERS }}]
    kafka_topic: RISK_AUDIT_RESULT_NOTIFY
    kafka_group_id: funding-risk-audit
  message:
    endpoint: message:9000
    timeout: 10s
  ga4:
    event_topic: ga4-event${RELEASE_BRANCH}
    source_system: funding
  appsflyer:
    enabled: "true"
    api_url: https://api3.appsflyer.com
    s2s_token: "${FUNDING_APPSFLYER_S2S_TOKEN}"
    ios_app_id: id6443948375
    android_app_id: com.decodeex.app.client
    ios_bundle_id: ""
    timeout: 5s
    max_attempts: 6
  lark:
    transfer_warning_bot_url: "${FUNDING_LARK_TRANSFER_WARNING_BOT_URL}"
    sys_account_reconcile_bot_url: "${FUNDING_LARK_SYS_ACCOUNT_RECONCILE_BOT_URL}"
  chain_up:
    api_url: "https://openapi.chainup.com"
    app_id: ce63979811e6cc4bc9a27e78b5df760c
    sub_wallet_id: 1828627
    public: 'MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAt4fw4H/wHlpc3N4c9EI/YShbRR9UtilTiRDY2C/8/xzC4/EhIwo45zsvDPQZCfN3wKZ+W/BUrPJcgyhTdqDyBMVdwpSq6s01x+ufvY65ehS3roqM0ChsySXFr0VZTHhS1TFB2oFbMLCeNPBUYDim4+2mtLoWqU3M+7syMv4s2zDRB0jbszx2x5mCgLr67as6Qv0uFNX1KDfHsXMAViA5BgC8i4w58JZvmnXHVqqcF23eFIGIKoCrcy+0BDSeFY2lEoOtWAXPtMNg5GXczRLHeRtlDisP8rWxJhXzjE7f8+oFrz9tcN7V9smTCCcaZ50QIWlDCLReNiHoxc7vhkH0UwIDAQAB'
    private: "${FUNDING_CHAIN_UP_PRIVATE}"
    sign_private: "${FUNDING_CHAIN_UP_SIGN_PRIVATE}"
  kafka:
    addr: [{{ KAFKA_BROKERS }}]
    group_id: funding-consumer-group${RELEASE_BRANCH}
    checkout_order_topic: payment-order${RELEASE_BRANCH}
    retry_limit: 10
    user_deposit_accumulation_topic: user_deposit_accumulation_topic
```

## 发布和验证

1. 核对 dev 的平台变量并保存草稿，检查渲染后的 MySQL、Redis 和 Kafka 地址。
2. 给 funding Pod 注入模板需要的环境变量。已使用 etcd 的部署先滚动更新 Pod，确认所有副本都能拿到新增变量，再发布引用它们的草稿。
3. 发布草稿。首次接入时，确认平台已有可读版本，然后设置 `CONFIG_SOURCE=etcd` 并滚动部署。
4. 确认服务正常启动，日志没有 `envexpand: missing variables` 或版本被拒的报错。如已接入监控，核对 `confsource_loaded_revision` 和平台当前 etcd revision 一致。
5. 验证数据库、Redis、Kafka 等依赖。当前 funding 在启动时读取配置并初始化客户端，修改连接地址或凭据后要滚动重启才能重建这些客户端。 [funding 服务入口](../../bifufx-funding/cmd/server/main.go#L45)

发布有误时，在配置中心「历史版本」回滚到上一可用版本。首次切换后如需回到文件模式，确认原配置文件及挂载仍可用，再去掉 `CONFIG_SOURCE` 并滚动重启。 [SDK 上线与回退说明](接入指南_配置中心SDK.md#7-上线与验证)
