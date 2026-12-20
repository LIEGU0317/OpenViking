import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const self = fileURLToPath(import.meta.url);

function live(pid) {
  try {
    const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    return !['Z', 'X'].includes(stat.slice(stat.lastIndexOf(')') + 2).split(' ')[0]);
  } catch (error) {
    if (error.code === 'ENOENT' || error.code === 'ESRCH') return false;
    throw error;
  }
}

async function startScheduler(repo, dir, phase) {
  const source = (file) => pathToFileURL(path.join(repo, 'superagent/packages/daemon/src', file));
  const { TaskManager } = await import(source('tasks.mjs'));
  const { MessageInbox } = await import(source('inbox.mjs'));
  const { InstanceLock } = await import(source('lock.mjs'));
  const lock = new InstanceLock(path.join(dir, 'daemon.lock'));
  lock.acquire();
  const db = new DatabaseSync(path.join(dir, 'state.sqlite3'));
  const inbox = new MessageInbox({ db, runtime: { snapshot: () => ({ work: { turnInProgress: true } }) } });
  const executor = {
    start({ onHeartbeat }) {
      const old = phase === 'restart' ? JSON.parse(fs.readFileSync(path.join(dir, 'initial.json'), 'utf8')) : null;
      const worker = spawn(process.execPath, [self, '--worker', dir, phase,
        JSON.stringify(old ? [live(old.worker), live(old.child)] : null)], { detached: true, stdio: 'ignore' });
      worker.once('spawn', () => {
        fs.writeFileSync(path.join(dir, `${phase}.group`), String(worker.pid));
        const stat = fs.readFileSync(`/proc/${worker.pid}/stat`, 'utf8');
        const start = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19];
        const boot = fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim();
        onHeartbeat?.({ pid: worker.pid, start: `${boot}:${start}` });
      });
      return { done: once(worker, 'exit'), stop: () => worker.kill() };
    },
  };
  const tasks = new TaskManager({ db, inbox, executor, config: { workspace: dir }, lineFor: (row) => row.content });
  if (phase === 'initial') {
    tasks.create({ title: 'restart check', runtime: 'codex', rows: [{ seq: 1, event_id: 'repro',
      connector_instance: 'test', source: 'test', scope_key: 'test:repro', content: 'sleep' }] });
  } else {
    await tasks.restore();
  }
}

function startWorker(dir, phase, previous) {
  const child = spawn('/bin/sh', ['-c', 'trap "" TERM; printf ready; exec sleep 120'], { stdio: ['ignore', 'pipe', 'inherit'] });
  child.stdout.once('data', () => {
    const file = path.join(dir, `${phase}.json`);
    fs.writeFileSync(`${file}.tmp`, JSON.stringify({ worker: process.pid, child: child.pid, previous }));
    fs.renameSync(`${file}.tmp`, file);
  });
  child.on('exit', () => process.exit(0));
}

async function reproduce(repo, expectation) {
  assert.equal(process.platform, 'linux', 'This reproduction needs Linux /proc and process groups');
  assert.ok(['overlap', 'clean'].includes(expectation), 'Expected outcome must be overlap or clean');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'superagent-worker-restart-'));
  const schedulers = [];
  try {
    const launch = async (phase) => {
      const scheduler = spawn(process.execPath, [self, '--scheduler', repo, dir, phase], { stdio: 'inherit' });
      schedulers.push(scheduler);
      const file = path.join(dir, `${phase}.json`);
      const deadline = performance.now() + 12_000;
      while (!fs.existsSync(file)) {
        assert.equal(scheduler.exitCode, null, `${phase} scheduler exited`);
        assert.ok(performance.now() < deadline, `Timed out waiting for ${phase} worker`);
        await delay(40);
      }
      const record = JSON.parse(fs.readFileSync(file, 'utf8'));
      return { scheduler, record };
    };
    const { scheduler, record: old } = await launch('initial');
    const exited = once(scheduler, 'exit');
    scheduler.kill('SIGKILL');
    assert.deepEqual(await exited, [null, 'SIGKILL']);
    assert.ok(live(old.worker) && live(old.child), 'Both old processes survive the scheduler crash');
    const { record: replacement } = await launch('restart');
    assert.ok(live(replacement.worker) && live(replacement.child));
    console.log(`Old processes executing when replacement started: worker=${replacement.previous[0]} child=${replacement.previous[1]}`);
    assert.deepEqual(replacement.previous, expectation === 'overlap' ? [true, true] : [false, false]);
  } finally {
    await Promise.all(schedulers.map(async (scheduler) => {
      if (scheduler.exitCode !== null || scheduler.signalCode !== null) return;
      const exited = once(scheduler, 'exit');
      scheduler.kill('SIGKILL');
      await exited;
    }));
    for (const phase of ['initial', 'restart']) {
      const file = path.join(dir, `${phase}.group`);
      if (!fs.existsSync(file)) continue;
      const worker = Number(fs.readFileSync(file, 'utf8'));
      try { process.kill(-worker, 'SIGKILL'); }
      catch (error) { if (error.code !== 'ESRCH') throw error; }
    }
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

const [mode, ...args] = process.argv.slice(2);
if (mode === '--scheduler') await startScheduler(...args);
else if (mode === '--worker') startWorker(args[0], args[1], JSON.parse(args[2]));
else await reproduce(path.resolve(mode ?? '.'), args[0] ?? 'clean');
