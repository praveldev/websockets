// A WebSocket that reconnects by itself and asks the server for its session back (`pravel:recover`).
// `url` is a string, or a function that returns one, so that every attempt can name another node.
function newer(a, b) { // true when the offset `a` is higher than `b`: compare the two parts as numbers
  const [am, an] = a.split('-').map(Number), [bm, bn] = b.split('-').map(Number);
  return am !== bm ? am > bm : an > bn;
}

function recoveringSocket(url, { onEvent, onSession, onUnreachable }) {
  let token = null, offset = null, limit = 500, tries = 0, ws, done = false;
  function open() {
    const started = Date.now();
    let wasOpen = false;
    ws = new WebSocket(typeof url === 'function' ? url() : url);
    ws.onopen = () => { wasOpen = true; tries = 0; ws.send(JSON.stringify({ event: 'pravel:recover', data: { token, offset } })); };
    ws.onmessage = ({ data }) => {
      const frame = JSON.parse(data);
      if (frame.event !== 'pravel:session') {
        if (frame.offset && (!offset || newer(frame.offset, offset))) offset = frame.offset; // never lower it
        return onEvent(frame);
      }
      offset = frame.data.offset; // where the page stands before the frames that follow: replaces any offset
      token = frame.data.token; // the old token is spent; null means this connection cannot be recovered
      onSession(frame.data); // `recovered: false` means: load the state of the page again
    };
    ws.onclose = ({ code }) => {
      if (Date.now() - started > 10000) limit = 500; // the connection lasted: start the backoff again
      // 1000: closed on purpose. 1008: refused, fix the cause first. 1009: the frame was too large.
      if (done || [1000, 1008, 1009].includes(code)) return;
      // A refused handshake (403, such as a refused origin) and an outage look the same: code 1006, never opened.
      // Tell the page once after ten such attempts, and go on trying; an open connection starts the count again.
      if (!wasOpen && ++tries === 10 && onUnreachable) onUnreachable();
      // Full jitter, so that clients do not come back together. After 1012 the first wait is up to 2 seconds.
      setTimeout(open, Math.random() * (code === 1012 && limit === 500 ? 2000 : limit));
      limit = Math.min(limit * 2, 30000);
    };
  }
  open();
  return {
    send: (event, data) => ws.send(JSON.stringify({ event, data })),
    get socket() { return ws; },
    logout() { done = true; token = offset = null; ws.close(1000); }, // drop the token with the user
  };
}
