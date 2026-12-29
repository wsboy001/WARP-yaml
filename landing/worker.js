export default {
  async fetch(request, env) { const UUID = env.UUID;
    if (request.headers.get("Upgrade") !== "websocket") {
      const u = new URL(request.url);
      if (u.pathname === "/check" && u.searchParams.get("k") === UUID.slice(0, 8)) {
        const r = await fetch("https://ipinfo.io/json");
        return new Response(await r.text(), { headers: { "content-type": "application/json" } });
      }
      return new Response("ok", { status: 200 });
    }
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    let remote = null, remoteWriter = null, headerDone = false, queue = Promise.resolve();
    const early = request.headers.get("sec-websocket-protocol") || "";
    const handle = async (chunk) => {
      if (!headerDone) {
        const data = new Uint8Array(chunk);
        const uuid = [...data.slice(1, 17)].map(b => b.toString(16).padStart(2, "0")).join("");
        const expect = UUID.replace(/-/g, "");
        if (uuid !== expect) { server.close(); return; }
        let i = 17;
        const optLen = data[i]; i += 1 + optLen;
        const cmd = data[i]; i += 1;
        if (cmd !== 1) { server.close(); return; }
        const port = (data[i] << 8) | data[i + 1]; i += 2;
        const atyp = data[i]; i += 1;
        let host;
        if (atyp === 1) { host = [...data.slice(i, i + 4)].join("."); i += 4; }
        else if (atyp === 2) { const len = data[i]; host = new TextDecoder().decode(data.slice(i + 1, i + 1 + len)); i += 1 + len; }
        else if (atyp === 3) {
          const parts = [];
          for (let j = 0; j < 8; j++) parts.push(((data[i + j * 2] << 8) | data[i + j * 2 + 1]).toString(16));
          host = parts.join(":"); i += 16;
        } else { server.close(); return; }
        const { connect } = await import("cloudflare:sockets");
        remote = connect({ hostname: host, port });
        remoteWriter = remote.writable.getWriter();
        headerDone = true;
        server.send(new Uint8Array([data[0], 0]));
        const rest = data.slice(i);
        if (rest.length) await remoteWriter.write(rest);
        remote.readable.pipeTo(new WritableStream({
          write(c) { try { server.send(c); } catch (e) {} },
          close() { try { server.close(); } catch (e) {} }
        })).catch(() => { try { server.close(); } catch (e) {} });
      } else if (remoteWriter) {
        await remoteWriter.write(chunk);
      }
    };
    if (early) {
      const bin = atob(early.replace(/-/g, "+").replace(/_/g, "/"));
      const bytes = Uint8Array.from(bin, c => c.charCodeAt(0));
      queue = queue.then(() => handle(bytes.buffer));
    }
    server.addEventListener("message", (e) => { queue = queue.then(() => handle(e.data)).catch(() => { try { server.close(); } catch (_) {} }); });
    server.addEventListener("close", () => { try { remote && remote.close(); } catch (e) {} });
    return new Response(null, { status: 101, webSocket: client });
  }
};
