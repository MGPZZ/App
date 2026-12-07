'use strict';

const position = document.getElementById('position');
const connection = document.getElementById('connection');
const socket = window.io?.({ path: '/waiting-room/socket.io', transports: ['websocket'] });
let timer, navigating = false, lastVersion = 0;

function schedule(delay) {
  clearTimeout(timer);
  if (!navigating) timer = setTimeout(poll, delay);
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
    position.textContent = '현재 대기 순번 ' + snapshot.position.toLocaleString('ko-KR') + '번';
    connection.textContent = '';
  }
}

async function poll() {
  try {
    const response = await fetch('/waiting-room/status', { cache: 'no-store', signal: AbortSignal.timeout(5000) });
    if (!response.ok) throw Error('unavailable');
    const snapshot = await response.json();
    update(snapshot);
    schedule(socket?.connected ? snapshot.retryMs + 5000 : Math.min(snapshot.retryMs || 3000, 5000));
  } catch {
    connection.textContent = '연결을 다시 시도하고 있습니다.';
    schedule(3000);
  }
}

socket?.on('status', snapshot => {
  update(snapshot);
  schedule(snapshot.retryMs + 5000);
});
socket?.on('disconnect', () => schedule(750));
socket?.on('connect_error', () => schedule(1000));
schedule(500);
