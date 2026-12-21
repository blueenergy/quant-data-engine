#!/bin/bash
# 脚本用途：quant_data_engine 项目每日市场数据同步任务
# 维护人：shuyolin
# 执行时间：周一到周五，按不同时段执行对应任务

# 不再需要激活虚拟环境 (Docker中直接运行)

# 定义通用变量（方便后续修改路径）
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${SCRIPT_DIR}/logs"
DATE=$(date +%Y%m%d)
mkdir -p "$LOG_DIR"  # 确保日志目录存在

# 辅助函数：同时输出到控制台和日志文件
log_msg() {
    local msg="[$(date +'%Y-%m-%d %H:%M:%S')] $1"
    echo "$msg"
}

# 检查并安装项目（如果尚未安装）
check_and_install_package() {
    if ! python -c "import quant_data_engine" &> /dev/null; then
        log_msg "未检测到已安装的 quant_data_engine 包，尝试安装..."
        pip install -e . &> /dev/null
        if [ $? -ne 0 ]; then
            log_msg "安装 quant_data_engine 包失败！"
            exit 1
        fi
        log_msg "quant_data_engine 包安装成功！"
        if [ $? -ne 0 ]; then
            log_msg "安装 quant_data_engine 包失败！"
            exit 1
        fi
        log_msg "quant_data_engine 包安装成功！"
    fi
}

check_and_install_quant_analyzer() {
    if ! python -c "import quant_analyzer" &> /dev/null; then
        log_msg "未检测到已安装的 quant_analyzer 包，尝试安装..."
        cd "${SCRIPT_DIR}/../quantAnalyzer" && pip install -e . &> /dev/null
        if [ $? -ne 0 ]; then
            log_msg "安装 quant_analyzer 包失败！"
            # Don't exit, just warn, as analysis is optional for sync success
        else
             log_msg "quant_analyzer 包安装成功！"
        fi
    fi
}

# ==================== 任务1：17:30 批量股票日线数据同步 ====================
run_stock_info_sync() {
    log_msg "开始执行股票基础信息(stock_info)同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_info_sync 2>&1 | tee -a ${LOG_DIR}/stock_info_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "股票基础信息(stock_info)同步任务执行成功！"
        run_stock_info_pinyin_backfill
    else
        log_msg "股票基础信息(stock_info)同步任务执行失败！查看日志：${LOG_DIR}/stock_info_${DATE}.log"
    fi
}

run_stock_info_delisted_sync() {
    # bak_basic 只返回当天有交易的票，退市股永远进不来，且在市票退市后
    # list_status 会一直停在 L。每周从 stock_basic 补一次身份字段。
    log_msg "开始执行退市/暂停股基础信息补录..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_info_sync --delisted-only 2>&1 | tee -a ${LOG_DIR}/stock_info_delisted_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "退市/暂停股基础信息补录成功！"
    else
        log_msg "退市/暂停股基础信息补录失败！查看日志：${LOG_DIR}/stock_info_delisted_${DATE}.log"
    fi
}

run_stock_info_pinyin_backfill() {
    local QF_DIR
    QF_DIR="$(cd "$SCRIPT_DIR/../quantFinance" && pwd)"
    if [ ! -f "$QF_DIR/tools/backfill_stock_info_pinyin.py" ]; then
        log_msg "跳过 stock_info 拼音回填：未找到 $QF_DIR/tools/backfill_stock_info_pinyin.py"
        return 0
    fi
    log_msg "开始执行 stock_info 拼音字段增量回填..."
    cd "$QF_DIR" && python tools/backfill_stock_info_pinyin.py --only-missing 2>&1 | tee -a ${LOG_DIR}/stock_info_pinyin_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "stock_info 拼音回填执行成功！"
    else
        log_msg "stock_info 拼音回填执行失败！查看日志：${LOG_DIR}/stock_info_pinyin_${DATE}.log"
    fi
}

# ==================== 任务2：17:30 批量股票日线数据同步 ====================
run_stock_daily_sync() {
    log_msg "开始执行股票日线数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_daily --mode by-date --days 1 2>&1 | tee -a ${LOG_DIR}/stock_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "股票日线数据同步任务执行成功！"
    else
        log_msg "股票日线数据同步任务执行失败！查看日志：${LOG_DIR}/stock_daily_${DATE}.log"
    fi

    # 回补最近 12 个交易日的 daily_basic：Tushare 的 PE/PB/PS_TTM 常在收盘后才发布，
    # 只抓当天会把「估值字段全空」的半空快照永久冻结（2026-10-21 全A PE 断线事故根因）。
    # --basic-only 只写 financial_daily_basic，不重写 volume_price；实测 12 天 ≈ 6 万条 / 20 秒。
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_daily --mode by-date --days 12 --basic-only 2>&1 | tee -a ${LOG_DIR}/stock_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "daily_basic 近 12 交易日回补成功！"
    else
        log_msg "daily_basic 近 12 交易日回补失败！查看日志：${LOG_DIR}/stock_daily_${DATE}.log"
    fi
}

run_stock_adj_factor_sync() {
    log_msg "开始执行股票复权因子同步任务（Tushare adj_factor -> Mongo stock_adj_factor）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_adj_factor_sync --mode by-date --days 1 2>&1 | tee -a ${LOG_DIR}/stock_adj_factor_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "股票复权因子同步任务执行成功！"
    else
        log_msg "股票复权因子同步任务执行失败！查看日志：${LOG_DIR}/stock_adj_factor_${DATE}.log"
    fi
}

# ==================== 任务3：17:45 指数日线数据同步 ====================
run_index_daily_sync() {
    log_msg "开始执行指数日线数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_index_daily --core --end $(date +%Y%m%d) 2>&1 | tee -a ${LOG_DIR}/index_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "指数日线数据同步任务执行成功！"
    else
        log_msg "指数日线数据同步任务执行失败！查看日志：${LOG_DIR}/index_daily_${DATE}.log"
    fi
}

run_fut_daily_sync() {
    log_msg "开始执行期货主力日线数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fut_daily --core --end $(date +%Y%m%d) 2>&1 | tee -a ${LOG_DIR}/fut_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "期货主力日线数据同步任务执行成功！"
    else
        log_msg "期货主力日线数据同步任务执行失败！查看日志：${LOG_DIR}/fut_daily_${DATE}.log"
    fi
}

run_index_dailybasic_sync() {
    log_msg "开始执行指数估值指标同步（index_dailybasic）..."
    check_and_install_package
    # 除 CAPE 三个 profile 外，额外同步宽基 ETF 渗透率需要的指数（同上证/沪深300/创业板）
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_index_dailybasic_sync \
        --indices hs300 sse_index gem_index 000016.SH 000905.SH 000852.SH 000688.SH \
        2>&1 | tee -a ${LOG_DIR}/index_dailybasic_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "指数估值指标同步任务执行成功！"
    else
        log_msg "指数估值指标同步任务执行失败！查看日志：${LOG_DIR}/index_dailybasic_${DATE}.log"
    fi
}

run_index_csindex_pe_sync() {
    log_msg "开始执行中证指数官网官方 PE 同步（index_csindex_pe）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_index_csindex_pe_sync \
        2>&1 | tee -a ${LOG_DIR}/index_csindex_pe_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "中证官方 PE 同步任务执行成功！"
    else
        log_msg "中证官方 PE 同步任务执行失败！查看日志：${LOG_DIR}/index_csindex_pe_${DATE}.log"
    fi
}

run_margin_sync() {
    log_msg "开始执行沪深两融汇总同步（margin）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_margin_sync \
        2>&1 | tee -a ${LOG_DIR}/margin_sync_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "沪深两融汇总同步任务执行成功！"
    else
        log_msg "沪深两融汇总同步任务执行失败！查看日志：${LOG_DIR}/margin_sync_${DATE}.log"
    fi
}

run_margin_sync_wait() {
    log_msg "开始执行沪深两融汇总同步（margin，等待补全模式）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_margin_sync --wait-until-complete \
        2>&1 | tee -a ${LOG_DIR}/margin_sync_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "沪深两融汇总同步（等待补全）执行成功！"
    else
        log_msg "沪深两融汇总同步（等待补全）执行失败！查看日志：${LOG_DIR}/margin_sync_${DATE}.log"
    fi
}

run_market_pe_aggregate() {
    log_msg "开始执行全A市盈率预聚合（financial_daily_basic -> market_pe_daily）..."
    check_and_install_package
    # --recent-days 是自然日窗口，必须覆盖抓取层的回补跨度（12 个交易日 ≈ 17+ 自然日），
    # 否则长假后第一个交易日重算不到节前坏日，坏日永远修不回来。
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_pe_aggregate \
        --recent-days 15 \
        2>&1 | tee -a ${LOG_DIR}/market_pe_aggregate_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "全A市盈率预聚合任务执行成功！"
    else
        log_msg "全A市盈率预聚合任务执行失败！查看日志：${LOG_DIR}/market_pe_aggregate_${DATE}.log"
    fi
}

# ==================== 任务3b：指数成分与权重 index_weight -> index_constituents ====================
run_index_constituents_sync() {
    log_msg "开始执行指数成分股同步（Tushare index_weight -> Mongo index_constituents）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_index_constituents_sync 2>&1 | tee -a ${LOG_DIR}/index_constituents_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "指数成分股同步任务执行成功！"
    else
        log_msg "指数成分股同步任务执行失败（退出码非0）！查看日志：${LOG_DIR}/index_constituents_${DATE}.log"
    fi
}

# ==================== 任务3e：主题补涨候选（天梯主线 ∩ 东财 ∩ 指数成分）====================
# 【2026-11-14 停用】该线已关闭（无正向 alpha），crontab 已注释掉；函数保留供手工调用。
# 候选成功后回补最近 N 个锚定日的 theme_lag_candidate_validation（默认 10）。
# 验证规则需要锚定日之后至少 2 根有效收盘；22:50 只跑当日会永远 insufficient_data，
# 因此每次都把最近 N 个锚定日重算一遍，T+2 数据到位后自动转成 computed。
# 可选环境变量：THEME_LAG_TRADE_DATE=YYYYMMDD（显式业务日）、THEME_LAG_INDEX_STORE_KEY（默认 csi1000）、
#   THEME_LAG_VALIDATE_BACKFILL_ANCHORS（回补锚定日数，默认 10）。
run_theme_lag_candidates_sync() {
    log_msg "开始执行主题补涨候选（theme_lag_candidates）..."
    check_and_install_package
    local TL_INDEX="${THEME_LAG_INDEX_STORE_KEY:-csi1000}"
    local TL_TD=""
    if [ -n "${THEME_LAG_TRADE_DATE:-}" ]; then
        TL_TD="${THEME_LAG_TRADE_DATE}"
    else
        TL_TD=$(cd "$SCRIPT_DIR" && python -c 'import sys
from quant_data_engine.config.settings import get_settings
from quant_data_engine.adapters.stock_adapter import StockAdapter
from quant_data_engine.tasks.run_theme_lag_candidates import resolve_trade_date
s = get_settings()
sa = StockAdapter(s.tushare_token or "", rate_limit_per_sec=s.rate_limit_per_sec)
if not sa.enabled:
    sys.exit(2)
print(resolve_trade_date(sa, None))') || true
    fi

    if [ -n "$TL_TD" ]; then
        log_msg "主题补涨：trade_date=${TL_TD} index_store_key=${TL_INDEX}（候选与验证共用）"
        cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_theme_lag_candidates \
            --trade-date "$TL_TD" --index-store-key "$TL_INDEX" 2>&1 | tee -a ${LOG_DIR}/theme_lag_${DATE}.log
    else
        log_msg "警告：无法解析业务日（可设置 THEME_LAG_TRADE_DATE）；以无参方式仅执行 theme_lag_candidates，不串联验证。"
        cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_theme_lag_candidates 2>&1 | tee -a ${LOG_DIR}/theme_lag_${DATE}.log
    fi

    if [ ${PIPESTATUS[0]} -ne 0 ]; then
        log_msg "主题补涨候选任务执行失败！查看日志：${LOG_DIR}/theme_lag_${DATE}.log"
        return
    fi
    log_msg "主题补涨候选任务执行成功！"

    log_msg "开始执行主题补涨验证回补（最近 ${THEME_LAG_VALIDATE_BACKFILL_ANCHORS:-10} 个锚定日）..."
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_theme_lag_candidate_validation \
        --index-store-key "$TL_INDEX" \
        --backfill-last-n "${THEME_LAG_VALIDATE_BACKFILL_ANCHORS:-10}" \
        --skip-empty 2>&1 | tee -a ${LOG_DIR}/theme_lag_validation_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "主题补涨验证回补任务执行成功！"
    else
        log_msg "主题补涨验证回补任务失败（退出码非0）。查看日志：${LOG_DIR}/theme_lag_validation_${DATE}.log"
    fi
}

# ==================== 任务4：18:00 ETF日线数据同步 ====================
run_etf_daily_sync() {
    log_msg "开始执行ETF日线数据同步任务（全量，自动发现Tushare所有在市ETF）..."
    check_and_install_package
    # 沪市 fund_share 当晚 23:00 后才发布，而本任务 ~16:10 就被 dispatcher 触发（见 crontab.txt:81），
    # 当天只能拿到深市。窗口回看 3 天，让上一交易日在次日运行时自动补齐（滞后 1 个交易日）。
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_etf_daily --all --start $(date -d '3 days ago' +%Y%m%d) --end $(date +%Y%m%d) 2>&1 | tee -a ${LOG_DIR}/etf_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "ETF日线数据同步任务执行成功！"
    else
        log_msg "ETF日线数据同步任务执行失败！查看日志：${LOG_DIR}/etf_daily_${DATE}.log"
    fi
}

# ==================== 任务4b：17:30 ETF 份额规模（etf_share_size，T+1 发布，3 天回看）====================
run_etf_share_size_sync() {
    log_msg "开始执行 ETF etf_share_size 同步（全市场在市 ETF，3 天回看）..."
    check_and_install_package
    # Tushare publishes day T's fund_share/etf_share_size on T+1.  A today-only
    # window always returns 0 rows and the missed day is never retried; look
    # back 3 days like run_etf_daily_sync so yesterday is filled on the next run.
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_etf_share_size --all --start $(date -d '3 days ago' +%Y%m%d) --end $(date +%Y%m%d) 2>&1 | tee -a ${LOG_DIR}/etf_share_size_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "ETF etf_share_size 同步任务执行成功！"
    else
        log_msg "ETF etf_share_size 同步任务执行失败！查看日志：${LOG_DIR}/etf_share_size_${DATE}.log"
    fi
}

# ==================== 任务5：18:15 财务数据同步 ====================
# 最近一个已结束的季末（YYYYMMDD）。2026-01 时 Q4 还没结束，所以要回退到上一年 1231。
_latest_quarter_end() {
    local y m
    y=$(date +%Y); m=$(date +%m)
    case "$m" in
        01|02|03) echo "$((y-1))1231" ;;
        04|05|06) echo "${y}0331" ;;
        07|08|09) echo "${y}0630" ;;
        *)        echo "${y}0930" ;;
    esac
}

# 该报告期的法定披露截止日。
_report_deadline() {
    case "$1" in
        *0331) echo "${1:0:4}0430" ;;
        *0630) echo "${1:0:4}0831" ;;
        *0930) echo "${1:0:4}1031" ;;
        *1231) echo "$(( ${1:0:4} + 1 ))0430" ;;
        *)     echo "$1" ;;
    esac
}

run_financial_sync() {
    log_msg "开始执行财务数据同步任务..."
    check_and_install_package
    # FINANCIAL_SYNC_PERIOD 语义：
    #   auto        — 自动取「最近已结束季末」，只在披露窗口内每日拉；窗口外每周一补跑迟到披露
    #   YYYYMMDD    — 固定报告期（手工补历史时用）
    #   留空/未设置 — 轻量模式：最近上市 + 测试条数
    # 注意：这里必须用 *_vip 全市场按报告期同步，单票循环拉不动 5000+ 只票。
    local period="${FINANCIAL_SYNC_PERIOD-}"
    if [ "${period}" = "auto" ]; then
        local qe deadline window_end today
        qe=$(_latest_quarter_end)
        deadline=$(_report_deadline "${qe}")
        window_end=$(date -d "${deadline} + 7 days" +%Y%m%d 2>/dev/null || echo "${deadline}")
        today=$(date +%Y%m%d)
        if [ "${today}" -le "${window_end}" ] || [ "$(date +%u)" = "1" ]; then
            period="${qe}"
            log_msg "财报同步自动滚动：报告期 ${period}（截止 ${deadline}）"
        else
            log_msg "财报同步自动滚动：${qe} 披露窗口已结束，跳过（每周一补跑迟到披露）"
            return 0
        fi
    fi
    if [ -n "${period}" ]; then
        # mainbz（主营构成）与财报同周期滚动；全市场走 fina_mainbz_vip 分页，幂等 upsert。
        cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_financial_sync --all --period "${period}" --data-types income,balance,cashflow,financial_indicator,mainbz 2>&1 | tee -a ${LOG_DIR}/financial_${DATE}.log
    else
        cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_financial_sync --recent-ipo 30 --test --data-types financial_indicator 2>&1 | tee -a ${LOG_DIR}/financial_${DATE}.log
    fi
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "财务数据同步任务执行成功！"
    else
        log_msg "财务数据同步任务执行失败！查看日志：${LOG_DIR}/financial_${DATE}.log"
    fi
}

run_dividend_sync() {
    # 分红送股增量：按公告日/除权日回看 7 天，全市场走 dividend_vip；
    # 与财报披露窗口无关，每个交易日都跑。
    log_msg "开始执行分红送股增量同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_dividend_sync --recent-days 7 2>&1 | tee -a ${LOG_DIR}/dividend_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "分红送股增量同步任务执行成功！"
    else
        log_msg "分红送股增量同步任务执行失败！查看日志：${LOG_DIR}/dividend_${DATE}.log"
    fi
}

# ==================== 任务6：18:30 资金流数据同步 ====================
run_moneyflow_sync() {
    log_msg "开始执行资金流数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_moneyflow_sync --days 1 2>&1 | tee -a ${LOG_DIR}/moneyflow_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "资金流数据同步任务执行成功！"
    else
        log_msg "资金流数据同步任务执行失败！查看日志：${LOG_DIR}/moneyflow_${DATE}.log"
    fi
}

# ==================== 任务6b：21:30 神奇九转同步 ====================
run_nineturn_sync() {
    log_msg "开始执行神奇九转（stk_nineturn）同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_nineturn_sync --days 1 --freq daily 2>&1 | tee -a ${LOG_DIR}/nineturn_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "神奇九转同步任务执行成功！"
    else
        log_msg "神奇九转同步任务执行失败！查看日志：${LOG_DIR}/nineturn_${DATE}.log"
    fi
}

# ==================== 任务6c：21:35 筹码分布（cyq_perf）同步 ====================
run_cyq_sync() {
    log_msg "开始执行筹码分布（cyq_perf）同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_cyq_sync --days 1 2>&1 | tee -a ${LOG_DIR}/cyq_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "筹码分布同步任务执行成功！"
    else
        log_msg "筹码分布同步任务执行失败！查看日志：${LOG_DIR}/cyq_${DATE}.log"
    fi
}

# ==================== 任务6c-2：21:45 筹码分布明细（cyq_chips，自选+持仓）同步 ====================
# cyq_chips 必须逐 ts_code 调用（不支持裸 trade_date 全市场）。标的取自
# finance.user_watchlists + finance.trader_positions，过滤为 A 股。
# --days 10 幂等覆盖最近 10 个日历日，漏拉/延迟会在下一次运行补上。
run_cyq_chips_sync() {
    log_msg "开始执行筹码分布明细（cyq_chips）同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_cyq_chips_sync --days 10 2>&1 | tee -a ${LOG_DIR}/cyq_chips_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "筹码分布明细同步任务执行成功！"
    else
        log_msg "筹码分布明细同步任务执行失败！查看日志：${LOG_DIR}/cyq_chips_${DATE}.log"
    fi
}

# ==================== 任务6d：19:10 龙虎榜（top_list/top_inst）同步 ====================
# T 日盘后公布。--days 3 覆盖今天 + 前两个交易日：按日 delete+insert 幂等，
# 若当日发布延迟（19:10 还没出），下一次运行会把漏的日子补上。
run_dragon_tiger_sync() {
    log_msg "开始执行龙虎榜（top_list/top_inst）同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_dragon_tiger_sync --days 3 --type daily 2>&1 | tee -a ${LOG_DIR}/dragon_tiger_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "龙虎榜同步任务执行成功！"
    else
        log_msg "龙虎榜同步任务执行失败！查看日志：${LOG_DIR}/dragon_tiger_${DATE}.log"
    fi
}

# ==================== 任务6e：周日 19:30 游资名录（hm_list）快照 ====================
run_hm_list_sync() {
    log_msg "开始执行游资名录（hm_list）快照同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_dragon_tiger_sync --type hm_list 2>&1 | tee -a ${LOG_DIR}/hm_list_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "游资名录同步任务执行成功！"
    else
        log_msg "游资名录同步任务执行失败！查看日志：${LOG_DIR}/hm_list_${DATE}.log"
    fi
}

# ==================== 任务7：18:30 业绩数据同步 ====================
# Tushare 的 report_rc 在报告日之后还会持续补录 5–6 天。`--days 1` 只覆盖昨天+今天，
# 周五/节假日前发布的研报会永久缺失（2026-11-01 实测 10-23/10-30/10-31 全缺，
# 10-26..10-29 只拿到 35–45%）。用 14 天重叠窗口自愈，覆盖最长假期 + 补录滞后。
run_earnings_sync() {
    log_msg "开始执行业绩数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_earnings_sync --days 14 2>&1 | tee -a ${LOG_DIR}/earnings_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "业绩数据同步任务执行成功！"
    else
        log_msg "业绩数据同步任务执行失败！查看日志：${LOG_DIR}/earnings_${DATE}.log"
    fi
}

# ==================== 任务：自选/持仓财报事件监控 ====================
# 19:00 watch  —— 检测当日正式财报披露（自选∪持仓），缺数则按票补三表，入队分析
# 21:00 digest —— 汇总当日已完成分析并推送钉钉
run_earnings_watch() {
    local mode="${1:-watch}"
    log_msg "开始执行自选/持仓财报事件监控（mode=${mode}）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_earnings_watch --mode "${mode}" 2>&1 | tee -a ${LOG_DIR}/earnings_watch_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "财报事件监控（${mode}）执行成功！"
    else
        log_msg "财报事件监控（${mode}）执行失败！查看日志：${LOG_DIR}/earnings_watch_${DATE}.log"
    fi
}

# ==================== 任务：公募基金持仓（fund_portfolio，建议每周） ====================
run_fund_portfolio_sync() {
    log_msg "开始执行公募基金持仓（fund_portfolio -> fund_holdings）同步..."
    check_and_install_package
    DAYS="${FUND_PORTFOLIO_ANN_DAYS:-14}"
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fund_portfolio_sync --ann-days "${DAYS}" 2>&1 | tee -a ${LOG_DIR}/fund_portfolio_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "公募基金持仓同步任务执行成功！"
    else
        log_msg "公募基金持仓同步任务执行失败！查看日志：${LOG_DIR}/fund_portfolio_${DATE}.log"
        return 1
    fi
}

run_overseas_equity_sync() {
    local market="$1"
    local dataset="$2"
    local extra="${3:-}"
    log_msg "开始执行 ${market} ${dataset} 同步..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_overseas_equity_sync --market "$market" --dataset "$dataset" $extra 2>&1 | tee -a ${LOG_DIR}/${market}_${dataset}_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "${market} ${dataset} 同步任务执行成功！"
    else
        log_msg "${market} ${dataset} 同步任务执行失败！查看日志：${LOG_DIR}/${market}_${dataset}_${DATE}.log"
    fi
}

run_hk_valuation_sync() {
    log_msg "开始执行港股全市场 PE/PB 快照（东财 push2）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_hk_valuation_sync --source auto 2>&1 | tee -a ${LOG_DIR}/hk_valuation_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "港股估值快照同步任务执行成功！"
    else
        log_msg "港股估值快照同步任务执行失败！查看日志：${LOG_DIR}/hk_valuation_${DATE}.log"
    fi
}

run_fund_basic_sync() {
    log_msg "开始执行公募基金基础信息（fund_basic）同步..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fund_basic_sync 2>&1 | tee -a ${LOG_DIR}/fund_basic_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "公募基金基础信息同步任务执行成功！"
    else
        log_msg "公募基金基础信息同步任务执行失败！查看日志：${LOG_DIR}/fund_basic_${DATE}.log"
        return 1
    fi
}

run_fund_inventory_snapshot() {
    log_msg "开始生成主动公募库存四态快照..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fund_inventory_snapshot 2>&1 | tee -a ${LOG_DIR}/fund_inventory_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "主动公募库存快照任务执行成功！"
    else
        log_msg "主动公募库存快照任务执行失败！查看日志：${LOG_DIR}/fund_inventory_${DATE}.log"
        return 1
    fi
}

run_fund_copywork_snapshot() {
    log_msg "开始生成公募抄作业快照（正式全持仓 + 未到期/前十大预览）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fund_copywork_snapshot 2>&1 | tee -a ${LOG_DIR}/fund_copywork_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "公募抄作业快照任务执行成功！"
    else
        log_msg "公募抄作业快照任务执行失败！查看日志：${LOG_DIR}/fund_copywork_${DATE}.log"
        return 1
    fi
}

# ==================== 任务8：18:45 市场情绪分析（阴阳谱，日线级） ====================
# Default: MA5 + MA30 (comma-separated). Override with SENTIMENT_MA_PERIODS.
run_sentiment_daily() {
    log_msg "开始执行市场情绪分析任务（阴阳谱 daily）..."
    check_and_install_package
    local MA_PERIODS="${SENTIMENT_MA_PERIODS:-5,30}"
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.analyze_market_sentiment \
        --granularity daily \
        --latest 1 \
        --ma-periods "${MA_PERIODS}" \
        2>&1 | tee -a ${LOG_DIR}/sentiment_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "市场情绪分析任务执行成功！(ma_periods=${MA_PERIODS})"
    else
        log_msg "市场情绪分析任务执行失败！查看日志：${LOG_DIR}/sentiment_${DATE}.log"
    fi
}

run_realtime_daily_k_sync() {
    log_msg "开始执行实时日K同步与实时日K阴阳谱任务..."
    check_and_install_package
    local EXTRA_ARGS=""
    if [ "${REALTIME_DAILY_K_ALLOW_OUTSIDE_SESSION:-0}" = "1" ]; then
        EXTRA_ARGS="--ignore-session"
    fi
    # Prefer multi-period list; fall back to single REALTIME_DAILY_K_MA_PERIOD for compat.
    local MA_PERIODS="${REALTIME_DAILY_K_MA_PERIODS:-}"
    if [ -z "${MA_PERIODS}" ]; then
        MA_PERIODS="${REALTIME_DAILY_K_MA_PERIOD:-5,30}"
    fi
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_realtime_daily_k_sync \
        --ma-periods "${MA_PERIODS}" \
        --batch-size "${REALTIME_DAILY_K_BATCH_SIZE:-500}" \
        ${EXTRA_ARGS} \
        2>&1 | tee -a ${LOG_DIR}/realtime_daily_k_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "实时日K同步与实时日K阴阳谱任务执行成功！(ma_periods=${MA_PERIODS})"
    else
        log_msg "实时日K同步与实时日K阴阳谱任务执行失败！查看日志：${LOG_DIR}/realtime_daily_k_${DATE}.log"
        return 1
    fi
}

run_realtime_daily_k_compare() {
    log_msg "开始执行实时日K与盘后日线等价性对比任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.compare_realtime_daily_k_eod \
        2>&1 | tee -a ${LOG_DIR}/realtime_daily_k_compare_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "实时日K等价性对比任务执行成功！"
    else
        log_msg "实时日K等价性对比任务执行失败！查看日志：${LOG_DIR}/realtime_daily_k_compare_${DATE}.log"
    fi
}

# ==================== 任务9：19:30 市场风险预警扫描（全行业） ====================
run_risk_scan() {
    log_msg "开始执行市场风险预警扫描任务（全行业）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_risk_scan \
        2>&1 | tee -a ${LOG_DIR}/risk_scan_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "市场风险预警扫描任务执行成功！"
    else
        log_msg "市场风险预警扫描任务执行失败！查看日志：${LOG_DIR}/risk_scan_${DATE}.log"
    fi
}

run_us_risk_scan() {
    log_msg "开始执行美股板块风险扫描（美东收盘后）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_risk_scan \
        --sectors us_semicon us_tech us_macro \
        2>&1 | tee -a ${LOG_DIR}/risk_scan_us_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "美股板块风险扫描成功！"
    else
        log_msg "美股板块风险扫描失败！查看日志：${LOG_DIR}/risk_scan_us_${DATE}.log"
    fi
}

run_a_risk_scan() {
    log_msg "开始执行A股板块风险扫描（A股收盘后）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_risk_scan \
        --sectors semicon semicon_eq finance consumer healthcare nev robot tourism aerospace \
        2>&1 | tee -a ${LOG_DIR}/risk_scan_a_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "A股板块风险扫描成功！"
    else
        log_msg "A股板块风险扫描失败！查看日志：${LOG_DIR}/risk_scan_a_${DATE}.log"
    fi
}

run_market_breadth_daily() {
    log_msg "开始执行A股每日广度原子指标预计算（涨跌/新高新低）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_breadth_daily \
        2>&1 | tee -a ${LOG_DIR}/market_breadth_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "A股每日广度原子指标预计算任务执行成功！"
    else
        log_msg "A股每日广度原子指标预计算任务执行失败！查看日志：${LOG_DIR}/market_breadth_${DATE}.log"
    fi
}

run_market_turnover_daily() {
    log_msg "开始执行A股分板块成交额日频聚合（股票五板块 + ETF 三类）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_turnover_daily \
        2>&1 | tee -a ${LOG_DIR}/market_turnover_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "A股分板块成交额日频聚合任务执行成功！"
    else
        log_msg "A股分板块成交额日频聚合任务执行失败！查看日志：${LOG_DIR}/market_turnover_${DATE}.log"
    fi
}

# 每 2 分钟跑一次，只记失败，成功不刷屏（一天 ~200 次）。
run_market_turnover_intraday() {
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_turnover_intraday \
        2>&1 | tee -a ${LOG_DIR}/market_turnover_intraday_${DATE}.log
    if [ ${PIPESTATUS[0]} -ne 0 ]; then
        log_msg "盘中分板块成交额聚合失败！查看日志：${LOG_DIR}/market_turnover_intraday_${DATE}.log"
    fi
}

# 每分钟跑一次，只记失败；筛股口径与日频 market_breadth_daily 一致。
run_market_breadth_intraday() {
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_breadth_intraday \
        2>&1 | tee -a ${LOG_DIR}/market_breadth_intraday_${DATE}.log
    if [ ${PIPESTATUS[0]} -ne 0 ]; then
        log_msg "盘中实时市场广度聚合失败！查看日志：${LOG_DIR}/market_breadth_intraday_${DATE}.log"
    fi
}

run_regime_scan() {
    log_msg "开始执行A股广度与估值扫描（MCL/兴登堡/CAPE）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_market_regime_scan \
        2>&1 | tee -a ${LOG_DIR}/regime_scan_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "A股广度与估值扫描任务执行成功！"
    else
        log_msg "A股广度与估值扫描任务执行失败！查看日志：${LOG_DIR}/regime_scan_${DATE}.log"
    fi
}

# ==================== 美股日线同步（美东收盘后，北京时间 06:30）====================
run_global_market_daily() {
    log_msg "开始执行美股/全球市场日线历史数据同步（yfinance）..."
    check_and_install_package
    # Pass secondary MongoDB URI for dual-write if configured
    SYNC_URI_ARG=""
    if [ -n "${SECONDARY_MONGO_URI:-}" ]; then
        SYNC_URI_ARG="--sync-uri ${SECONDARY_MONGO_URI}"
    fi
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_global_market_daily_sync \
        ${SYNC_URI_ARG} \
        2>&1 | tee -a ${LOG_DIR}/global_market_daily_${DATE}.log
    # Capture the python exit code before running anything else: PIPESTATUS is
    # reset by every command, and a bare log_msg in the else branch used to
    # swallow the failure so supercronic reported "job succeeded".
    rc=${PIPESTATUS[0]}
    if [ "$rc" -eq 0 ]; then
        log_msg "美股日线数据同步成功！"
    else
        log_msg "美股日线数据同步失败！查看日志：${LOG_DIR}/global_market_daily_${DATE}.log"
    fi
    return "$rc"
}

# ==================== 亚洲指数日线（收盘后当天，17:05）====================
# 06:30 的 global_market_daily 是按美股收盘（北京 04:00-05:00）排的，对亚洲市场
# 来说那时还没收盘 —— 当天那根要等**次日** 06:30 才写进去。于是 16:00 港股收盘后
# 到次日早上，K 线只能靠 global_market_quotes.forming 那根（数值对，但标「未收盘」）。
#
# 这里在所有亚洲市场收盘后（A股 15:00、台湾 13:30、日本 14:00、韩国 14:30、
# 港股 16:00）补跑一次 Yahoo 日线，当天晚上就是正式 K 线。
#
# 不用 tushare：它的发布时间不确定（有时 22:00 才有），Yahoo 盘中就已有当天 bar
# 且收盘后即为定型值（实测与 tushare 493/493 天完全一致）。
# HSTECH.HK 不在列表里 —— Yahoo 对它没有日线历史，仍由 06:45 的 index_global_sync 供数。
ASIA_DAILY_SYMBOLS="^HSI ^HSCE ^KS11 ^TWII ^N225 000001.SS"

run_global_market_daily_asia() {
    log_msg "开始执行亚洲指数日线同步（yfinance，收盘后当天）..."
    check_and_install_package
    SYNC_URI_ARG=""
    if [ -n "${SECONDARY_MONGO_URI:-}" ]; then
        SYNC_URI_ARG="--sync-uri ${SECONDARY_MONGO_URI}"
    fi
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_global_market_daily_sync \
        ${SYNC_URI_ARG} \
        --symbols ${ASIA_DAILY_SYMBOLS} \
        2>&1 | tee -a ${LOG_DIR}/global_market_daily_asia_${DATE}.log
    rc=${PIPESTATUS[0]}
    if [ "$rc" -eq 0 ]; then
        log_msg "亚洲指数日线同步成功！"
    else
        log_msg "亚洲指数日线同步失败！查看日志：${LOG_DIR}/global_market_daily_asia_${DATE}.log"
    fi
    return "$rc"
}

# ==================== 离岸人民币日线（tushare fx_daily，Yahoo 无历史）====================
run_fx_daily_sync() {
    log_msg "开始执行离岸人民币日线同步（tushare fx_daily）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_fx_daily_sync \
        2>&1 | tee -a ${LOG_DIR}/fx_daily_${DATE}.log
    rc=${PIPESTATUS[0]}
    if [ "$rc" -eq 0 ]; then
        log_msg "离岸人民币日线同步成功！"
    else
        log_msg "离岸人民币日线同步失败！查看日志：${LOG_DIR}/fx_daily_${DATE}.log"
    fi
    return "$rc"
}

# ==================== 全球指数日线（tushare index_global）====================
# 两种用途：
#   1) 主源：HKTECH -> HSTECH.HK。Yahoo 对 HSTECH.HK 任何 range/interval 都只给 1 根，
#      跟 USDCNH=X 一样没有日线历史；实时报价仍走 Yahoo。
#   2) 补缺：HSI/N225/KS11/TWII -> ^HSI/^N225/^KS11/^TWII。2026-11-25 Yahoo 把
#      所有亚洲指数的日线 bar 回退成 OHLC 全 null，06:30 同步跳过 → ^HSI/^N225
#      丢了那根。本任务排在 Yahoo 同步之后，只补 Yahoo 缺失的日期，不覆盖已有值。
run_index_global_sync() {
    log_msg "开始执行全球指数日线同步（tushare index_global）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_index_global_sync \
        2>&1 | tee -a ${LOG_DIR}/index_global_${DATE}.log
    rc=${PIPESTATUS[0]}
    if [ "$rc" -eq 0 ]; then
        log_msg "全球指数日线同步成功！"
    else
        log_msg "全球指数日线同步失败！查看日志：${LOG_DIR}/index_global_${DATE}.log"
    fi
    return "$rc"
}

# ==================== 任务：15:45 行业与ETF数据同步及聚合分析 ====================
run_industry_sync() {
    log_msg "开始执行行业与ETF数据同步及聚合分析任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_industry_sync --auto 2>&1 | tee -a ${LOG_DIR}/industry_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "行业与ETF数据同步及聚合分析任务执行成功！"
    else
        log_msg "行业与ETF数据同步及聚合分析任务执行失败！查看日志：${LOG_DIR}/industry_${DATE}.log"
    fi
}

# ==================== 任务6：15:30 连板天梯数据同步 ====================
run_ladder_sync() {
    log_msg "开始执行连板天梯数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_ladder_sync 2>&1 | tee -a ${LOG_DIR}/ladder_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "连板天梯数据同步任务执行成功！"
        
        # Trigger Analysis immediately
        check_and_install_quant_analyzer
        log_msg "触发连板天梯AI分析..."
        # Go to quantAnalyzer dir or use -m if installed
        # We need to ensure we use the same python env and config
        
        # Run analysis (capture output to existing log or new log)
        python -m quant_analyzer.main --action analyze_daily 2>&1 | tee -a ${LOG_DIR}/ladder_${DATE}.log
        
    else
        log_msg "连板天梯数据同步任务执行失败！查看日志：${LOG_DIR}/ladder_${DATE}.log"
    fi
}

run_limit_up_narrative() {
    # 第二参数 force：删掉当日旧任务后重新入队。
    # 15:10 那次必须带 force —— ladder 数据 15:04 才定稿，而 enqueue_task 见到当日已有
    # pending/processing/completed 任务就跳过（盘中若被手动跑过一次，不带 force 会被顶掉）。
    local force_flag=""
    [ "${1:-}" = "force" ] && force_flag="--force"

    log_msg "开始执行涨停全景市场动向总结（ladder_sync → narrative 入队${force_flag:+，强制重跑}）..."
    check_and_install_package

    # Step 1: 先同步连板天梯（依赖 daily_limit_up + limit_up_ladder）
    log_msg "[1/2] 同步连板天梯数据..."
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_ladder_sync 2>&1 | tee -a ${LOG_DIR}/limit_up_narrative_${DATE}.log
    if [ ${PIPESTATUS[0]} -ne 0 ]; then
        log_msg "连板天梯同步失败，终止 narrative 入队。查看日志：${LOG_DIR}/limit_up_narrative_${DATE}.log"
        return 1
    fi

    # Step 2: 入队 narrative 任务
    log_msg "[2/2] 入队涨停全景市场动向总结任务${force_flag:+（--force 覆盖当日旧任务）}..."
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_limit_up_narrative ${force_flag} 2>&1 | tee -a ${LOG_DIR}/limit_up_narrative_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "涨停全景总结任务已入队，等待 quantAnalyzer 消费"
    else
        log_msg "涨停全景总结入队失败！查看日志：${LOG_DIR}/limit_up_narrative_${DATE}.log"
    fi
}

# ==================== 任务8b：周六 周线（Tushare weekly → stock_weekly）====================
run_stock_weekly_sync() {
    log_msg "开始执行股票周线同步（Tushare weekly，最近 1 个完整 ISO 周）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_weekly --end "$(date +%Y%m%d)" --recent-weeks 1 2>&1 | tee -a ${LOG_DIR}/stock_weekly_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "股票周线同步任务执行成功！"
    else
        log_msg "股票周线同步任务执行失败！查看日志：${LOG_DIR}/stock_weekly_${DATE}.log"
    fi
}

# ==================== 任务8c：每月 1 日 月线（Tushare monthly → stock_monthly）====================
run_stock_monthly_sync() {
    log_msg "开始执行股票月线同步（Tushare monthly，上一自然月）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_stock_monthly --end "$(date +%Y%m%d)" --recent-months 1 2>&1 | tee -a ${LOG_DIR}/stock_monthly_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "股票月线同步任务执行成功！"
    else
        log_msg "股票月线同步任务执行失败！查看日志：${LOG_DIR}/stock_monthly_${DATE}.log"
    fi
}

# ==================== 任务8d：申万行业指数日线（Tushare sw_daily，每日自动）====================
run_sw_daily_sync() {
    log_msg "开始执行申万行业指数日线同步（Tushare sw_daily）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_sw_industry_backfill --sync daily --resume 2>&1 | tee -a ${LOG_DIR}/sw_daily_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "申万行业指数日线同步任务执行成功！"
    else
        log_msg "申万行业指数日线同步任务执行失败！查看日志：${LOG_DIR}/sw_daily_${DATE}.log"
    fi
}

# ==================== 任务8e：申万行业指数周线（sw_daily → sw_weekly，pandas resample，每日自动）====================
run_sw_weekly_sync() {
    log_msg "开始执行申万行业指数周线同步（sw_daily → sw_weekly，pandas resample）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_sw_industry_backfill --sync weekly --resume 2>&1 | tee -a ${LOG_DIR}/sw_weekly_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "申万行业指数周线同步任务执行成功！"
    else
        log_msg "申万行业指数周线同步任务执行失败！查看日志：${LOG_DIR}/sw_weekly_${DATE}.log"
    fi
}

# ==================== 任务8f：申万行业指数月线（sw_daily → sw_monthly，pandas resample，每日自动）====================
run_sw_monthly_sync() {
    log_msg "开始执行申万行业指数月线同步（sw_daily → sw_monthly，pandas resample）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_sw_industry_backfill --sync monthly --resume 2>&1 | tee -a ${LOG_DIR}/sw_monthly_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "申万行业指数月线同步任务执行成功！"
    else
        log_msg "申万行业指数月线同步任务执行失败！查看日志：${LOG_DIR}/sw_monthly_${DATE}.log"
    fi
}

# ==================== 任务8g：申万行业成分股（Tushare index_member_all → sw_index_member，每日自动）====================
run_sw_member_sync() {
    log_msg "开始执行申万行业成分股同步（Tushare index_member_all → sw_index_member）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_sw_industry_backfill --sync members --src SW2021 2>&1 | tee -a ${LOG_DIR}/sw_member_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "申万行业成分股同步任务执行成功，开始物化 stock_info SW 字段（sw_l1/l2/l3）..."
        cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.backfill_stock_info_sw_fields --src SW2021 2>&1 | tee -a ${LOG_DIR}/sw_stock_info_${DATE}.log
        if [ ${PIPESTATUS[0]} -eq 0 ]; then
            log_msg "stock_info SW 字段物化任务执行成功！"
        else
            log_msg "stock_info SW 字段物化任务执行失败！查看日志：${LOG_DIR}/sw_stock_info_${DATE}.log"
        fi
    else
        log_msg "申万行业成分股同步任务执行失败！查看日志：${LOG_DIR}/sw_member_${DATE}.log"
    fi
}

# ==================== 宏观数据同步：国内宏观（月/季，策略B跳过）====================
run_cn_macro_sync() {
    log_msg "开始执行国内宏观数据同步（shibor/LPR/PMI/CPI/PPI/M2/社融/GDP）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_cn_macro_sync 2>&1 | tee -a ${LOG_DIR}/cn_macro_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "国内宏观数据同步任务执行成功！"
    else
        log_msg "国内宏观数据同步任务执行失败！查看日志：${LOG_DIR}/cn_macro_${DATE}.log"
    fi
}

# ==================== 宏观数据同步：美国利率（日频）====================
run_us_rates_sync() {
    log_msg "开始执行美国利率数据同步（tycr/trycr/tbr/tltr/trltr）..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_us_rates_sync 2>&1 | tee -a ${LOG_DIR}/us_rates_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "美国利率数据同步任务执行成功！"
    else
        log_msg "美国利率数据同步任务执行失败！查看日志：${LOG_DIR}/us_rates_${DATE}.log"
    fi
}

# ==================== 任务9：热股数据同步 (THS + DC) ====================
run_hot_stock_sync() {
    log_msg "开始执行热股数据同步任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_hot_stock_sync --source all 2>&1 | tee -a ${LOG_DIR}/hot_stock_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "热股数据同步任务执行成功！"
    else
        log_msg "热股数据同步任务执行失败！查看日志：${LOG_DIR}/hot_stock_${DATE}.log"
    fi
}

# ==================== 数据运维任务：MongoDB 夜间备份 ====================
run_mongodb_backup() {
    log_msg "开始执行 MongoDB 夜间备份任务..."
    check_and_install_package
    cd "$SCRIPT_DIR" && python -m quant_data_engine.tasks.run_mongodb_backup 2>&1 | tee -a ${LOG_DIR}/mongodb_backup_${DATE}.log
    if [ ${PIPESTATUS[0]} -eq 0 ]; then
        log_msg "MongoDB 夜间备份任务执行成功！"
    else
        log_msg "MongoDB 夜间备份任务执行失败！查看日志：${LOG_DIR}/mongodb_backup_${DATE}.log"
    fi
}

# ==================== 任务调用入口（按参数执行对应任务） ====================
case "$1" in
    stockinfo)
        run_stock_info_sync
        ;;
    stockinfo_delisted)
        run_stock_info_delisted_sync
        ;;
    stock)
        run_stock_daily_sync
        ;;
    stock_adj_factor)
        run_stock_adj_factor_sync
        ;;
    index)
        run_index_daily_sync
        ;;
    index_dailybasic)
        run_index_dailybasic_sync
        ;;
    index_csindex_pe)
        run_index_csindex_pe_sync
        ;;
    margin_sync)
        run_margin_sync
        ;;
    margin_sync_wait)
        run_margin_sync_wait
        ;;
    market_pe_aggregate)
        run_market_pe_aggregate
        ;;
    index_constituents)
        run_index_constituents_sync
        ;;
    theme_lag)
        run_theme_lag_candidates_sync
        ;;
    etf)
        run_etf_daily_sync
        ;;
    fut)
        run_fut_daily_sync
        ;;
    etf_share_size)
        run_etf_share_size_sync
        ;;
    financial)
        run_financial_sync
        run_dividend_sync
        ;;
    dividend)
        run_dividend_sync
        ;;
    moneyflow)
        run_moneyflow_sync
        ;;
    nineturn)
        run_nineturn_sync
        ;;
    cyq)
        run_cyq_sync
        ;;
    cyq_chips)
        run_cyq_chips_sync
        ;;
    earnings)
        run_earnings_sync
        ;;
    earnings_watch)
        run_earnings_watch watch
        ;;
    earnings_watch_digest)
        run_earnings_watch digest
        ;;
    fund_portfolio)
        run_fund_portfolio_sync
        ;;
    fund_basic)
        run_fund_basic_sync
        ;;
    hk_basic)
        run_overseas_equity_sync hk basic
        ;;
    hk_tradecal)
        run_overseas_equity_sync hk tradecal
        ;;
    hk_daily)
        run_overseas_equity_sync hk daily "--days 1"
        ;;
    hk_valuation)
        run_hk_valuation_sync
        ;;
    us_basic)
        run_overseas_equity_sync us basic
        ;;
    us_tradecal)
        run_overseas_equity_sync us tradecal
        ;;
    us_daily)
        run_overseas_equity_sync us daily "--days 1"
        ;;
    fund_inventory)
        run_fund_inventory_snapshot
        ;;
    fund_copywork)
        run_fund_copywork_snapshot
        ;;
    sentiment)
        run_sentiment_daily
        ;;
    realtime_daily_k)
        run_realtime_daily_k_sync
        ;;
    realtime_daily_k_compare)
        run_realtime_daily_k_compare
        ;;
    industry)
        run_industry_sync
        ;;
    ladder)
        run_ladder_sync
        ;;
    limit_up_narrative)
        run_limit_up_narrative "${2:-}"
        ;;
    dragon_tiger)
        run_dragon_tiger_sync
        ;;
    hm_list)
        run_hm_list_sync
        ;;
    risk_scan)
        run_risk_scan
        ;;
    risk_scan_us)
        run_us_risk_scan
        ;;
    risk_scan_a)
        run_a_risk_scan
        ;;
    market_breadth)
        run_market_breadth_daily
        ;;
    market_turnover)
        run_market_turnover_daily
        ;;
    market_turnover_intraday)
        run_market_turnover_intraday
        ;;
    market_breadth_intraday)
        run_market_breadth_intraday
        ;;
    regime_scan)
        run_regime_scan
        ;;
    global_market_daily)
        run_global_market_daily
        ;;
    global_market_daily_asia)
        run_global_market_daily_asia
        ;;
    fx_daily_sync)
        run_fx_daily_sync
        ;;
    index_global_sync)
        run_index_global_sync
        ;;
    cn_macro_sync)
        run_cn_macro_sync
        ;;
    us_rates_sync)
        run_us_rates_sync
        ;;
    hotstock)
        run_hot_stock_sync
        ;;
    mongodb_backup)
        run_mongodb_backup
        ;;
    stock_weekly)
        run_stock_weekly_sync
        ;;
    stock_monthly)
        run_stock_monthly_sync
        ;;
    sw_daily)
        run_sw_daily_sync
        ;;
    sw_weekly)
        run_sw_weekly_sync
        ;;
    sw_monthly)
        run_sw_monthly_sync
        ;;
    sw_member)
        run_sw_member_sync
        ;;
    daily)
        # 执行所有日线相关任务
        run_stock_daily_sync
        sleep 30
        run_stock_adj_factor_sync
        sleep 30
        run_index_daily_sync
        sleep 30
        run_index_constituents_sync
        sleep 30
        run_etf_daily_sync
        ;;
    all)
        # 一次性执行所有任务（测试用）
        run_ladder_sync
        sleep 60
        run_stock_daily_sync
        sleep 60
        run_stock_adj_factor_sync
        sleep 60
        run_index_daily_sync
        sleep 60
        run_index_constituents_sync
        sleep 60
        run_etf_daily_sync
        sleep 60
        run_financial_sync
        sleep 60
        run_dividend_sync
        sleep 60
        run_moneyflow_sync
        ;;
    *)
        echo "用法：$0 {stockinfo|stockinfo_delisted|stock|stock_adj_factor|stock_weekly|stock_monthly|sw_daily|sw_weekly|sw_monthly|sw_member|index|index_dailybasic|index_constituents|margin_sync|market_pe_aggregate|theme_lag|etf|etf_share_size|financial|moneyflow|nineturn|earnings|fund_portfolio|fund_basic|fund_inventory|fund_copywork|ladder|limit_up_narrative|dragon_tiger|hm_list|risk_scan|industry|sentiment|realtime_daily_k|realtime_daily_k_compare|hotstock|cyq_chips|mongodb_backup|hk_basic|hk_tradecal|hk_daily|hk_valuation|us_basic|us_tradecal|us_daily|daily|all}"
        echo "  stockinfo - 执行股票基础信息(stock_info)同步任务"
        echo "  stockinfo_delisted - 从 stock_basic 补录退市/暂停股身份字段（每周）"
        echo "  stock     - 执行股票日线数据同步任务"
        echo "  stock_adj_factor - 股票复权因子（Tushare adj_factor -> Mongo stock_adj_factor）"
        echo "  stock_weekly  - 股票周线（weekly → stock_weekly，建议每周六 cron）"
        echo "  stock_monthly - 股票月线（monthly → stock_monthly，建议每月 1 日 cron）"
        echo "  sw_daily      - 申万行业指数日线（Tushare sw_daily，每日自动同步）"
        echo "  sw_weekly     - 申万行业指数周线（sw_daily → sw_weekly，每日自动汇聚）"
        echo "  sw_monthly    - 申万行业指数月线（sw_daily → sw_monthly，每日自动汇聚）"
        echo "  sw_member     - 申万行业成分股（index_member_all → sw_index_member，并物化 stock_info SW 字段）"
        echo "  index     - 执行指数日线数据同步任务"
        echo "  index_dailybasic - 指数估值指标（index_dailybasic -> index_daily_basic，沪深300/上证/创业板/上证50/中证500/中证1000/科创50）"
        echo "  margin_sync - 沪深两融交易汇总（Tushare margin -> margin_market_daily，建议次日 08:30 cron）"
        echo "  market_pe_aggregate - 全A谐波市盈率（financial_daily_basic -> market_pe_daily ALLA.WI，建议 19:35 cron）"
        echo "  index_constituents - 指数成分与权重（index_weight -> Mongo index_constituents，建议每日指数日线之后）"
        echo "  dc_concept_index|dc_concept_members - 已废弃（空操作）；概念由 theme_lag 内 Tushare 在线拉取"
        echo "  theme_lag       - 主题补涨候选；成功后同锚定日跑 theme_lag_candidate_validation（日志 theme_lag_validation_*.log）"
        echo "  etf       - 执行ETF日线数据同步任务"
        echo "  etf_share_size - 执行 Tushare etf_share_size -> Mongo etf_share_size（建议 19 点后）"
        echo "  financial - 执行财务数据同步任务"
        echo "  dividend - 分红送股增量同步（dividend_vip，回看 7 天）"
        echo "  moneyflow - 执行资金流数据同步任务"
        echo "  nineturn  - 执行神奇九转（stk_nineturn）同步任务"
        echo "  earnings  - 执行业绩数据同步任务"
        echo "  earnings_watch - 自选/持仓财报事件检测（缺数补三表 + 入队分析），19:00"
        echo "  earnings_watch_digest - 汇总当日财报分析并推送钉钉，21:00"
        echo "  fund_portfolio - 公募基金持仓（Tushare fund_portfolio -> fund_holdings）"
        echo "  fund_basic     - 公募基金基础信息（Tushare fund_basic 全市场 -> fund_basic）"
        echo "  hk_basic / hk_tradecal / hk_daily - 港股列表/日历/日线（独立集合，不混入 A 股）"
        echo "  hk_valuation - 港股全市场 PE/PB 快照（东财；工作日 18:30）"
        echo "  us_basic / us_tradecal / us_daily - 美股列表/日历/日线（us_daily 需单独权限）"
        echo "  fund_inventory - 主动公募库存四态快照（fund_holdings -> fund_inventory_snapshots）"
        echo "  fund_copywork  - 公募抄作业快照（正式全持仓 + 未到期/前十大预览）"
        echo "  ladder    - 执行连板天梯数据同步任务"
        echo "  limit_up_narrative [force] - 入队涨停全景市场动向总结任务（15:10 收盘后；force 覆盖当日旧任务）"
        echo "  dragon_tiger - 龙虎榜 daily（Tushare top_list/top_inst -> top_list/top_inst，建议 19:10 cron）"
        echo "  hm_list      - 游资名录快照（Tushare hm_list -> hm_list，建议周日 cron）"
        echo "  risk_scan - 执行市场风险预警扫描（全行业，建议 19:30 cron）"
        echo "  global_market_daily - 美股/全球市场日线同步（yfinance，建议 06:30 cron）"
        echo "  global_market_daily_asia - 亚洲指数日线同步（yfinance，收盘后当天，建议 17:05 cron）"
        echo "  cn_macro_sync   - 国内宏观数据同步（shibor/LPR/PMI/CPI/PPI/M2/社融/GDP，建议 19:40 cron；月/季数据策略B跳过）"
        echo "  us_rates_sync   - 美国利率数据同步（日频收益率曲线，建议 06:35 紧跟 global_market_daily）"
        echo "  fx_daily_sync   - 离岸人民币日线（tushare fx_daily USDCNH.FXCM，Yahoo 无历史，建议 06:40）"
        echo "  index_global_sync - 全球指数日线（tushare index_global；HKTECH 主源 + HSI/N225/KS11/TWII 补缺，建议 06:45）"
        echo "  industry  - 执行行业与ETF数据同步及聚合任务"
        echo "  sentiment - 执行市场情绪（阴阳谱）分析任务"
        echo "  realtime_daily_k - 执行实时日K同步与实时日K阴阳谱任务"
        echo "  realtime_daily_k_compare - 对比实时日K快照与盘后Tushare日线"
        echo "  market_breadth_intraday - 盘中实时市场广度（同 market_breadth_daily 筛股口径）"
        echo "  hotstock  - 执行热股数据同步任务（THS + DC）"
        echo "  mongodb_backup - 执行 MongoDB 夜间备份并上传到 TOS/S3"
        echo "  daily     - 执行所有日线数据同步任务（股票+指数+ETF）"
        echo "  all       - 执行所有任务（测试用）"
        exit 1
        ;;
esac

task_status=$?
exit "$task_status"