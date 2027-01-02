#!/bin/bash
# 更新部署文件与镜像并重启。任何一步失败都会停下，不会重建容器。
set -euo pipefail

cd "$(dirname "$0")"

# 与 docker-compose.yml 中的服务名、container_name 一致
SERVICE=twitter-ero-video-ranking-downloader

log() {
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*"
}

log "备份本地配置..."
CONFIG_BACKUP=""
if [ -f config.json ]; then
    CONFIG_BACKUP=$(mktemp /tmp/config.json.XXXXXX)
    cp config.json "$CONFIG_BACKUP"
    log "配置已备份到 $CONFIG_BACKUP"
fi

log "同步最新部署文件..."

# 获取当前分支名
CURRENT_BRANCH="$(git rev-parse --abbrev-ref HEAD)"

# 拉取远程最新代码
git fetch origin --prune

# 强制重置到远程分支，保证本地代码 100% 被远程覆盖
git reset --hard "origin/${CURRENT_BRANCH}"

# 只清理未被 .gitignore 忽略的未跟踪文件。
# 不能加 -x：那会连同 .env、下载目录和数据库一起删掉
git clean -fd -e .env -e config.json -e nas_downloads -e downloads

# 恢复用户配置
if [ -n "$CONFIG_BACKUP" ] && [ -f "$CONFIG_BACKUP" ]; then
    cp "$CONFIG_BACKUP" config.json
    rm -f "$CONFIG_BACKUP"
    log "用户配置已恢复"
fi

log "拉取最新镜像..."
docker compose pull

# 旧版镜像把下载历史存在容器内部的 /app/history.db，重建容器就会丢失，必须先搬进持久卷。
# 新版不再写这个文件，所以日常更新时这一步什么都不做。
# 函数在 if 条件里调用时 set -e 不生效，每一步都要自己检查。
migrate_history() {
    local container changes running work suffix
    container="$(docker ps -aq --filter "name=^/${SERVICE}\$")" || return 1
    [ -n "$container" ] || return 0
    changes="$(docker diff "$container")" || return 1
    grep -qE '^[AC] /app/history\.db$' <<<"$changes" || return 0

    log "发现旧容器里的下载历史，正在迁移..."
    running="$(docker inspect -f '{{.State.Running}}' "$container")" || return 1
    work="$(mktemp -d)" || return 1
    # 先停下再复制，避免复制到写了一半的数据库；已经停止的容器同样可以复制
    if [ "$running" = true ]; then
        docker stop "$container" >/dev/null || return 1
    fi
    if docker cp "$container:/app/history.db" "$work/" \
        && { ! grep -qE '^[AC] /app/history\.db-wal$' <<<"$changes" \
             || docker cp "$container:/app/history.db-wal" "$work/" 2>/dev/null \
             || true; } \
        && docker compose run --rm --no-deps -T -v "$work:/legacy:ro" "$SERVICE" \
            python -m app.migrate_history /legacy/history.db; then
        rm -rf "$work"
        return 0
    fi
    log "迁移失败，复制出来的旧历史保留在 $work"
    if [ "$running" = true ]; then
        docker start "$container" >/dev/null && log "旧容器已重新启动，继续使用旧版本"
    fi
    return 1
}

if ! migrate_history; then
    log "下载历史没有迁移成功，已停止更新，旧容器和数据都没有改动。请根据上面的提示处理后重试。"
    exit 1
fi

log "重启容器..."
docker compose up -d

# 清理旧版本遗留的悬空镜像，回收磁盘
docker image prune -f

log "更新完成"
docker compose ps
