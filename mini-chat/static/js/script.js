    let ws;
    const logEl = document.getElementById('log');

    function addLog(msg, cls) {
        const d = document.createElement('div');
            d.className = 'msg ' + (cls || '');
            d.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
            logEl.appendChild(d);
            logEl.scrollTop = logEl.scrollHeight;
        }

    document.getElementById('connect').addEventListener('click', () => {
        const id = document.getElementById('userid').value.trim();
        if (!id) return alert('Informe um id (query param ?id=)');
        const url = `${location.origin.replace(/^http/, 'ws')}/ws?id=${encodeURIComponent(id)}`;
        ws = new WebSocket(url);

        ws.onopen = () => {
            addLog('Conectado', 'system');
            document.getElementById('connect').disabled = true;
            document.getElementById('disconnect').disabled = false;
        };
        ws.onmessage = (ev) => {
        try {
            const data = JSON.parse(ev.data);
            if (data.type === 'system') {
                addLog(`SYSTEM: ${data.text}`, 'system');
            } else if (data.type === 'chat') {
                addLog(`${data.user}${data.room ? ' @' + data.room : ''}: ${data.text}`);
            } else if (data.type === 'private') {
                addLog(`(PRIVATE) ${data.user}: ${data.text}`);
            } else {
                addLog(JSON.stringify(data));
            }
            } catch (e) {
                addLog('mensagem não-JSON: ' + ev.data);
            }
        };
        ws.onclose = (e) => {
            addLog('Desconectado', 'system');
            document.getElementById('connect').disabled = false;
            document.getElementById('disconnect').disabled = true;
        };
        ws.onerror = (err) => {
            console.error(err);
            addLog('Erro no socket: ' + err, 'system');
        };
    });

    document.getElementById('disconnect').addEventListener('click', () => {
        if (ws) ws.close();
    });

    document.getElementById('send').addEventListener('click', () => {
        const text = document.getElementById('text').value;
        const room = document.getElementById('room').value;
        if (!ws || ws.readyState !== WebSocket.OPEN) return alert('não conectado');
        const msg = { type: 'chat', text: text, room: room };
        ws.send(JSON.stringify(msg));
        document.getElementById('text').value = '';
    });

    document.getElementById('joinRoom').addEventListener('click', () => {
        const room = document.getElementById('room').value;
        if (!room) return alert('informe sala');
        ws.send(JSON.stringify({ type: 'join', room: room }));
    });

    document.getElementById('leaveRoom').addEventListener('click', () => {
        const room = document.getElementById('room').value;
        if (!room) return alert('informe sala');
        ws.send(JSON.stringify({ type: 'leave', room: room }));
    });