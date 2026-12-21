#!/usr/bin/env bash
# ==============================================================================
# 准备 Engine IT 所需的真实连接器 PDK Shaded Jar（含 spec.json 校验）
# ==============================================================================
# 对标 tapstate scripts/build-real-connectors.sh，支持三种模式：
#   1. --from-nexus <bomVersion>     （推荐，PR/发版秒级拉取，需已配置内网 Nexus settings.xml）
#   2. --checkout <connectors-dir>   （本地复用 tapdata-connectors 仓库，仅局部编译所需连接器）
#   3. --from-dir <existing-dir>     （从已有目录汇聚校验并复制到目标目录）
#
# 默认连接器列表：mysql,mongodb,postgres
# 默认输出目录：  ~/.tapdata/it-connector-jars（RealConnectorGate 自动发现）
#
# 用法示例：
#   ./scripts/prepare-connectors.sh --checkout ../tapdata-connectors
#   ./scripts/prepare-connectors.sh --checkout ../tapdata-connectors --modules mysql,postgres
#   ./scripts/prepare-connectors.sh --from-nexus 2.0.12.20261102.1
#   ./scripts/prepare-connectors.sh --from-dir /path/to/downloaded-jars
# ==============================================================================

set -euo pipefail

DEST_DIR="${HOME}/.tapdata/it-connector-jars"
MODULES_CSV="mysql,mongodb,postgres"
MODE=""
SOURCE_ARG=""

usage() {
    awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --from-nexus)
            MODE="nexus"
            SOURCE_ARG="${2:?--from-nexus 需要传入 connectors-bom 版本号}"
            shift 2
            ;;
        --checkout)
            MODE="checkout"
            SOURCE_ARG="${2:?--checkout 需要传入本地 tapdata-connectors 仓库路径}"
            shift 2
            ;;
        --from-dir)
            MODE="dir"
            SOURCE_ARG="${2:?--from-dir 需要传入包含连接器 jar 的目录路径}"
            shift 2
            ;;
        --modules)
            MODULES_CSV="${2:?--modules 需要逗号分隔的连接器 ID，例如 mysql,mongodb,postgres}"
            shift 2
            ;;
        --dest)
            DEST_DIR="${2:?--dest 需要目标输出目录路径}"
            shift 2
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "未知参数: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [[ -z "$MODE" ]]; then
    echo "错误：必须指定 --from-nexus / --checkout / --from-dir 之一。" >&2
    usage >&2
    exit 2
fi

mkdir -p "$DEST_DIR"

module_path_of() {
    case "$1" in
        mysql)      echo "connectors/mysql-connector" ;;
        mongodb)    echo "connectors/mongodb-connector" ;;
        postgres|postgresql) echo "connectors/postgres-connector" ;;
        oracle)     echo "connectors/oracle-connector" ;;
        sqlserver|mssql) echo "connectors/mssql-connector" ;;
        *)          echo "connectors/${1}-connector" ;;
    esac
}

artifact_id_of() {
    case "$1" in
        postgresql) echo "postgres-connector" ;;
        sqlserver)  echo "mssql-connector" ;;
        *)          echo "${1}-connector" ;;
    esac
}

verify_shaded_jar() {
    local jar="$1"
    if [[ ! -f "$jar" || ! -s "$jar" ]]; then
        return 1
    fi
    if command -v unzip >/dev/null 2>&1; then
        unzip -Z1 "$jar" 2>/dev/null | grep -iE '^[^/]*spec[^/]*\.json$' >/dev/null
    else
        jar tf "$jar" 2>/dev/null | grep -iE '^[^/]*spec[^/]*\.json$' >/dev/null
    fi
}

IFS=',' read -r -a MODULES <<< "$MODULES_CSV"

if [[ "$MODE" == "checkout" ]]; then
    if [[ ! -d "$SOURCE_ARG" ]]; then
        echo "错误：本地连接器仓库不存在: $SOURCE_ARG" >&2
        exit 1
    fi
    PL_LIST=""
    for m in "${MODULES[@]}"; do
        mp="$(module_path_of "$m")"
        PL_LIST="${PL_LIST:+${PL_LIST},}${mp}"
    done
    echo "==> 在 ${SOURCE_ARG} 局部编译连接器模块: ${PL_LIST}"
    (
        cd "$SOURCE_ARG"
        mvn -B -pl "$PL_LIST" -am package -DskipTests=true -DskipITs=true -T 2C
    )
    for m in "${MODULES[@]}"; do
        mp="$(module_path_of "$m")"
        aid="$(artifact_id_of "$m")"
        found=""
        # 按文件体积降序优先选 assembly fat shaded jar，避免误命中同目录下几百 KB 的薄包
        while IFS= read -r candidate; do
            if verify_shaded_jar "$candidate"; then
                found="$candidate"
                break
            fi
        done < <(find "${SOURCE_ARG}/${mp}/target" -maxdepth 1 -type f -name "${aid}*.jar" \
            ! -name "*-sources.jar" ! -name "*-javadoc.jar" ! -name "*-tests.jar" ! -name "original-*" \
            -exec ls -1S {} + 2>/dev/null || true)
        if [[ -z "$found" ]]; then
            echo "错误：未在 ${SOURCE_ARG}/${mp}/target 找到包含 spec.json 的有效 shaded jar" >&2
            exit 1
        fi
        dest_file="${DEST_DIR}/${aid}-1.0-SNAPSHOT.jar"
        rm -f "$dest_file"
        cp "$found" "$dest_file"
        echo "  [OK] $m -> ${dest_file} (source: $(basename "$found"))"
    done
elif [[ "$MODE" == "nexus" ]]; then
    TMP_POM_DIR="$(mktemp -d)"
    trap 'rm -rf "$TMP_POM_DIR"' EXIT
    {
        cat <<EOF
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>io.tapdata.it</groupId>
  <artifactId>connector-downloader</artifactId>
  <version>1.0.0</version>
  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>io.tapdata</groupId>
        <artifactId>connectors-bom</artifactId>
        <version>${SOURCE_ARG}</version>
        <type>pom</type>
        <scope>import</scope>
      </dependency>
    </dependencies>
  </dependencyManagement>
  <dependencies>
EOF
        for m in "${MODULES[@]}"; do
            aid="$(artifact_id_of "$m")"
            cat <<EOF
    <dependency>
      <groupId>io.tapdata</groupId>
      <artifactId>${aid}</artifactId>
    </dependency>
EOF
        done
        cat <<EOF
  </dependencies>
</project>
EOF
    } > "${TMP_POM_DIR}/pom.xml"
    echo "==> 按 connectors-bom:${SOURCE_ARG} 从 Nexus 拉取连接器: ${MODULES_CSV}"
    mvn -B -f "${TMP_POM_DIR}/pom.xml" dependency:copy-dependencies \
        -DincludeGroupIds=io.tapdata \
        -DexcludeTransitive=true \
        -DoutputDirectory="$DEST_DIR"
    for m in "${MODULES[@]}"; do
        aid="$(artifact_id_of "$m")"
        jar_file="$(find "$DEST_DIR" -maxdepth 1 -type f -name "${aid}*.jar" | head -n 1 || true)"
        if [[ -z "$jar_file" ]] || ! verify_shaded_jar "$jar_file"; then
            echo "错误：拉取的连接器 ${m} 缺失或不含 spec.json: ${jar_file:-<none>}" >&2
            exit 1
        fi
        echo "  [OK] $m -> ${jar_file}"
    done
elif [[ "$MODE" == "dir" ]]; then
    if [[ ! -d "$SOURCE_ARG" ]]; then
        echo "错误：源目录不存在: $SOURCE_ARG" >&2
        exit 1
    fi
    for m in "${MODULES[@]}"; do
        aid="$(artifact_id_of "$m")"
        found=""
        while IFS= read -r candidate; do
            if verify_shaded_jar "$candidate"; then
                found="$candidate"
                break
            fi
        done < <(find -L "$SOURCE_ARG" -maxdepth 3 -type f -name "${aid}*.jar" \
            ! -name "*-sources.jar" ! -name "*-javadoc.jar" ! -name "*-tests.jar" ! -name "original-*" | sort)
        if [[ -z "$found" ]]; then
            echo "错误：未在 ${SOURCE_ARG} 找到包含 spec.json 的 ${m} shaded jar" >&2
            exit 1
        fi
        cp -f "$found" "$DEST_DIR/"
        echo "  [OK] $m -> ${DEST_DIR}/$(basename "$found")"
    done
fi

echo "==> 全部连接器 Shaded Jar 已就绪于: ${DEST_DIR}"
