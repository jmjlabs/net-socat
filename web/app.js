(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const bridgeBadge = document.getElementById("bridgeBadge");
  const leftEl = document.getElementById("leftSpec");
  const rightEl = document.getElementById("rightSpec");
  const dirEl = document.getElementById("direction");
  const hexEl = document.getElementById("hexTrace");
  const payloadEl = document.getElementById("payload");

  const presets = {
    "tcp-fork": {
      left: "TCP-LISTEN:8080,fork,reuseaddr,bind=127.0.0.1",
      right: "TCP:10.0.4.12:9000",
      dir: "bi",
      hex: "true",
      payload: "GET /v1/health HTTP/1.1\r\nHost: upstream.internal\r\n\r\n"
    },
    unix: {
      left: "STDIO",
      right: "UNIX-CONNECT:/var/run/docker.sock",
      dir: "bi",
      hex: "true",
      payload: "GET /v1.45/info HTTP/1.0\r\n\r\n"
    },
    "file-append": {
      left: "-",
      right: "FILE:/var/log/socat-audit.log,create,append",
      dir: "-u",
      hex: "false",
      payload: "2026-12-22T09:54:00Z event=pipeline_flushed status=ok\n"
    },
    udp: {
      left: "UDP-LISTEN:5353,fork",
      right: "UDP:10.0.0.2:53",
      dir: "bi",
      hex: "true",
      payload: "dns-datagram-bridge-frame"
    }
  };

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = presets[btn.dataset.preset];
      if (!p) return;
      leftEl.value = p.left;
      rightEl.value = p.right;
      dirEl.value = p.dir;
      hexEl.value = p.hex;
      payloadEl.value = p.payload;
      runBridge();
    });
  });

  function runBridge() {
    if (typeof window.jmjDemoDispatch !== "function") return;
    const res = JSON.parse(window.jmjDemoDispatch(JSON.stringify({
      left_spec: leftEl.value,
      right_spec: rightEl.value,
      direction: dirEl.value,
      payload: payloadEl.value,
      hex_trace: hexEl.value === "true"
    })));

    if (res.error) {
      bridgeBadge.textContent = "Spec Error";
      term.textContent = "net-socat: " + res.error;
      return;
    }

    bridgeBadge.textContent = res.left_parsed.kind + " <=> " + res.right_parsed.kind;
    let out = "--- Parsed Endpoint Descriptors ---\n" +
      "Left  : " + JSON.stringify(res.left_parsed) + "\n" +
      "Right : " + JSON.stringify(res.right_parsed) + "\n\n" +
      "--- Bridged Output ---\n" + res.peer_output;
    if (res.hex_trace) {
      out += "\n\n--- Directional Wire Trace (-x) ---\n" + res.hex_trace;
    }
    term.textContent = out;

    document.getElementById("mLR").textContent = (res.stats && res.stats.left_to_right_bytes) || 0;
    document.getElementById("mRL").textContent = (res.stats && res.stats.right_to_left_bytes) || 0;
    document.getElementById("mLKind").textContent = res.left_parsed.kind;
    document.getElementById("mRKind").textContent = res.right_parsed.kind;
  }

  document.getElementById("spliceBtn").addEventListener("click", runBridge);

  async function bootWasm() {
    try {
      const go = new Go();
      const result = await WebAssembly.instantiateStreaming(fetch("./demo.wasm"), go.importObject);
      go.run(result.instance);
      badge.textContent = "Go 1.27 WASM Active";
      badge.classList.add("ready");
      runBridge();
    } catch (err) {
      badge.textContent = "WASM Load Failed";
      term.textContent = "Unable to load demo.wasm: " + err.message;
    }
  }

  bootWasm();
})();
