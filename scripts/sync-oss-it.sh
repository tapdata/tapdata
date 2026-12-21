#!/usr/bin/env bash
# ==============================================================================
# 一键同步本分支开源测试底座到本地 ~/.m2（供开源与企业仓 IT 复用）
# ==============================================================================
# 作用：
#   1. 检查当前 JDK 是否为 17（Engine IT 硬要求）；
#   2. 离线安装 manager(tm-common,tm-api,tm-oss,tm-sdk) / iengine-app(lib + test-jar)；
#      （公共底座 tapdata-test-support 已独立迁移至 tapdata/tapdata-baseit 仓库发布）
#   3. 可选探测 DBForge /healthz 与本地连接器 Shaded Jar 目录。
#
# 用法：
#   ./scripts/sync-oss-it.sh                 # 同步开源底座到 ~/.m2（默认离线 -o）
#   ./scripts/sync-oss-it.sh --online        # 首次依赖未缓存时允许在线拉取（绝不带 -U）
#   ./scripts/sync-oss-it.sh --check-env     # 仅检查 JDK 17 / DBForge / 连接器目录，不编译
# ==============================================================================

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OFFLINE_FLAG="-o"
CHECK_ONLY=false

for arg in "$@"; do
    case "$arg" in
        --online)    OFFLINE_FLAG="" ;;
        --check-env) CHECK_ONLY=true ;;
        -h|--help)
            awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
            exit 0
            ;;
        *)
            echo "未知参数: $arg" >&2
            exit 2
            ;;
    esac
done

# 1. JDK 17 检查
JAVA_BIN="${JAVA_HOME:+${JAVA_HOME}/bin/}java"
if ! command -v "$JAVA_BIN" >/dev/null 2>&1; then
    echo "[FAIL] 未找到 java，请先设置 JAVA_HOME 指向 JDK 17。" >&2
    exit 1
fi
JAVA_VER="$("$JAVA_BIN" -version 2>&1 | head -n 1)"
if [[ "$JAVA_VER" != *'"17.'* ]]; then
    echo "[WARN] 当前 Java 不是 JDK 17（$JAVA_VER）；Engine IT 强制要求 JDK 17（如 Zulu 17）。" >&2
else
    echo "[OK] Java: $JAVA_VER"
fi

# 2. 环境配置与 DBForge /healthz 快速探测（兼容 ~/.tapdata/it.env 与 .env.it.local）
read_env_var() {
    local key="$1"
    local val="${!key:-}"
    if [[ -n "$val" ]]; then
        echo "$val"
        return
    fi
    for f in "${ROOT_DIR}/.env.it.local" "${HOME}/.tapdata/it.env"; do
        if [[ -f "$f" ]]; then
            local line
            line="$(grep -E "^(export[[:space:]]+)?${key}=" "$f" | tail -n 1 || true)"
            if [[ -n "$line" ]]; then
                val="${line#*=}"
                val="${val%\"}"
                val="${val#\"}"
                val="${val%\'}"
                val="${val#\'}"
                echo "$val"
                return
            fi
        fi
    done
}

DBF_EP="$(read_env_var DBF_IT_ENDPOINT)"
if [[ -n "$DBF_EP" ]]; then
    if curl -fsS --max-time 5 "${DBF_EP%/}/healthz" >/dev/null 2>&1; then
        echo "[OK] DBForge /healthz 可达: ${DBF_EP}"
    else
        echo "[WARN] DBForge /healthz 探测失败（若走代理或内网请检查网络）: ${DBF_EP}" >&2
    fi
else
    echo "[INFO] 未配置 DBF_IT_ENDPOINT（可在 ~/.tapdata/it.env 或 .env.it.local 配置）"
fi

CONN_DIR="$(read_env_var ENGINE_IT_CONNECTOR_JAR_DIR)"
if [[ -z "$CONN_DIR" && -d "${HOME}/.tapdata/it-connector-jars" ]]; then
    CONN_DIR="${HOME}/.tapdata/it-connector-jars"
fi
if [[ -n "$CONN_DIR" && -d "$CONN_DIR" ]]; then
    JAR_COUNT="$(find "$CONN_DIR" -maxdepth 2 -type f -name '*-connector*.jar' | wc -l | tr -d ' ')"
    echo "[OK] 连接器目录: ${CONN_DIR}（匹配 ${JAR_COUNT} 个 connector jar）"
else
    echo "[INFO] 未检测到预置连接器目录（Engine IT 将回退扫描 ~/.m2/repository/io/tapdata，或运行 ./scripts/prepare-connectors.sh）"
fi

if [[ "$CHECK_ONLY" == "true" ]]; then
    exit 0
fi

echo "==> 安装开源业务测试底座（TM 接口模块 + iengine-app lib/test-jar）到 ~/.m2 ..."
cd "$ROOT_DIR"
mvn ${OFFLINE_FLAG} install \
    -pl manager/tm-common,manager/tm-api,manager/tm-oss,manager/tm-sdk,iengine/iengine-app \
    -am \
    -DskipTests \
    -DskipITs=true \
    -Dmaven.javadoc.skip=true

echo "==> 同步完成！现在可直接运行开源与企业仓 IT（mvn -o -Pit -pl <模块> verify -Dit.test=<类名>）。"
