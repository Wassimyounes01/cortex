'use strict';
// Example CORTEX module — stands in for a recursive-learning cycle. Appends one cycle
// so `cortex run` sees the ledger grow. Replace with your own learner.
const fs = require('fs'), path = require('path');
const LEDGER = path.join(__dirname, '.cortex', 'recursive-learn.jsonl');
fs.mkdirSync(path.dirname(LEDGER), { recursive: true });
const line = { ts: new Date().toISOString(), cycle: 'demo', signals: 3, surprises: 1, learning: 'example insight' };
fs.appendFileSync(LEDGER, JSON.stringify(line) + '\n');
console.log('recursive-learn cycle appended');
