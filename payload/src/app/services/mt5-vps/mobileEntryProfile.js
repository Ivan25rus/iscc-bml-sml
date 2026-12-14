'use strict';

const fs = require('fs');
const path = require('path');
const { createHash } = require('crypto');
const { followers } = require('./sizing');
const { primaryRisk } = require('./primaryRisk');
const { entryRiskLimit } = require('./entryRisk');
const { timeExitConfig } = require('./timeExit');
const { clean } = require('./cardDrafts');
const { resolveLevelOrderDefaults } = require('../levelOrder/strategy');
const { resolveMarketChunkPercent } = require('../levelOrder/marketZone');

function readCardDrafts(directory) {
  const file = path.join(directory, 'index-card-drafts.json');
  try {
    if (fs.statSync(file).size <= 4096) return JSON.parse(fs.readFileSync(file, 'utf8'));
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  return {};
}

function buildProfile(mt5, levels, rules, drafts, defaultRiskUsd = () => null) {
  const primaryAccount = String(mt5.account);
  if (!/^[1-9][0-9]{0,15}$/.test(primaryAccount)) throw Error('Нужен основной счёт MT5');
  const close = timeExitConfig(mt5), policy = primaryRisk(mt5);
  const copyAccounts = followers(mt5).filter(row => row.enabled).map(({ enabled, ...row }) => row);
  const excludePrimary = mt5.primaryTradingEnabled === false;
  const minStop = rules.rules?.minStopPoints;
  const maxQty = rules.rules?.maxQty;
  const minimumStopPoints = minStop?.enabled === false ? 0 : minStop?.byInstrumentType?.FX ?? minStop?.default ?? 0;
  const quantityLimit = maxQty?.enabled === false ? null : maxQty?.byInstrumentType?.FX ?? maxQty?.default ?? null;
  const enabled = close.enabled && (minStop?.enabled === false || !minStop?.fn) && (!excludePrimary || copyAccounts.length > 0);
  const symbols = {};
  for (const ticker of ['USTEC', 'SPX500']) {
    const resolved = resolveLevelOrderDefaults(levels, ticker);
    const draft = clean(drafts?.[ticker]);
    const stopOffsetPts = Number(draft.stopOffsetPts ?? resolved.stopOffsetPts);
    const takeProfitPts = Number(draft.takeProfitPts ?? resolved.takeProfitPts ?? 0);
    const maxLot = Number(resolved.maxLot);
    const { stopMode, fillPriority } = resolved;
    const riskUsd = policy.mode === 'usd' ? Number(draft.risk ?? defaultRiskUsd(ticker) ?? 0) : 0;
    const ready = [stopOffsetPts, takeProfitPts, maxLot, riskUsd].every(Number.isFinite) && stopOffsetPts > 0
      && takeProfitPts >= 0 && maxLot >= 0 && (policy.mode !== 'usd' || riskUsd > 0);
    symbols[ticker] = { enabled: ready, stopMode, stopOffsetPts: ready ? stopOffsetPts : 0,
      takeProfitPts: ready ? takeProfitPts : 0, maxLot: ready ? maxLot : 0,
      ...(fillPriority ? { fillPriority } : {}), ...(policy.mode === 'usd' ? { riskUsd } : {}),
      chunkPercent: resolveMarketChunkPercent(levels, ticker) };
  }
  const profile = { enabled, desktopRisk: true, autoSync: true, primaryAccount, primaryRisk: policy,
    ...(excludePrimary ? {excludePrimary:true} : {}),
    followers: copyAccounts, closeTime: close.time, entryRiskLimitUsd: entryRiskLimit(mt5), minimumStopPoints, quantityLimit, symbols };
  return { ...profile, profileId: createHash('sha256').update(JSON.stringify(profile)).digest('hex').slice(0, 24) };
}

module.exports = { buildProfile, readCardDrafts };
