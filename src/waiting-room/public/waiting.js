'use strict';

const position = document.getElementById('position');
const connection = document.getElementById('connection');
const socket = window.io?.({ path: '/waiting-room/socket.io', transports: ['websocket'] });
let timer, navigating = false, lastVersion = 0;
let sequence, processed = 0, receivingProgress = false;

function schedule(delay) {
  clearTimeout(timer);
  if (!navigating) timer = setTimeout(poll, delay);
}

function showPosition(value) {
  position.textContent = '현재 대기 순번 약 ' + value.toLocaleString('ko-KR') + '번째';
  connection.textContent = '';
}

function showProgress(value) {
  if (navigating || !Number.isSafeInteger(value) || !sequence || value < processed || value >= sequence) return;
  processed = value;
  showPosition(sequence - processed);
}

function update(snapshot) {
  if (navigating || snapshot.version < lastVersion) return;
  lastVersion = snapshot.version || lastVersion;
  if (['active','reserved','missing'].includes(snapshot.state)) {
    navigating = true;
    clearTimeout(timer);
    socket?.disconnect();
    // Re-enter through the server's validated return path.
    location.reload();
    return;
  }
  if (snapshot.state === 'queued') {
    if (Number.isSafeInteger(snapshot.sequence)) {
      sequence = snapshot.sequence;
      showProgress(Math.max(processed, snapshot.processed));
    } else {
      showPosition(snapshot.position);
    }
  }
}

async function poll() {
  try {
    const response = await fetch('/waiting-room/status', { cache: 'no-store', signal: AbortSignal.timeout(5000) });
    if (!response.ok) throw Error('unavailable');
    const snapshot = await response.json();
    update(snapshot);
    if (!receivingProgress) {
      schedule(socket?.connected ? snapshot.retryMs + 5000 : Math.min(snapshot.retryMs || 3000, 5000));
    }
  } catch {
    if (receivingProgress) return;
    connection.textContent = '연결을 다시 시도하고 있습니다.';
    schedule(3000);
  }
}

socket?.on('status', snapshot => {
  update(snapshot);
  if (navigating) return;
  receivingProgress = snapshot.state === 'queued' && Number.isSafeInteger(snapshot.sequence);
  if (receivingProgress) clearTimeout(timer);
  else schedule(snapshot.retryMs + 5000);
});
socket?.on('progress', showProgress);
socket?.on('disconnect', () => {
  receivingProgress = false;
  schedule(750);
});
socket?.on('connect_error', () => schedule(1000));
schedule(500);
