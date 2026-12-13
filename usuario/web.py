#!/usr/bin/env python3
"""Interface Web mínima: publica pedidos de transporte no Kafka.

Usa o MESMO formato JSON do usuario.py, então a ponte e o ARGoS não mudam.
"""
import json
import os
import threading
import uuid
from datetime import datetime

from flask import Flask, jsonify, request
from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
TOPICO = "tarefas-transporte"
LIMITE = 2.3
ZONAS = {
    "norte": ("Zona Norte", 0.0, 2.0),
    "sul": ("Zona Sul", 0.0, -2.0),
    "leste": ("Zona Leste", 2.0, 0.0),
    "oeste": ("Zona Oeste", -2.0, 0.0),
}

app = Flask(__name__)

# O produtor é criado no primeiro pedido (assim a página abre mesmo se o Kafka demorar)
_produtor = None
_trava = threading.Lock()


def obter_produtor():
    global _produtor
    with _trava:
        if _produtor is None:
            _produtor = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                acks="all",
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            )
        return _produtor


@app.get("/")
def index():
    return PAGINA


@app.post("/api/pedido")
def pedido():
    dados = request.get_json(silent=True) or {}

    carga = str(dados.get("carga", "")).upper()
    if carga not in ("A", "B"):
        return jsonify(erro="Escolha a carga (A ou B)."), 400

    destino = str(dados.get("destino", ""))
    if destino in ZONAS:
        nome_destino, x, y = ZONAS[destino]
    elif destino == "coord":
        try:
            x = float(str(dados.get("x", "")).replace(",", "."))
            y = float(str(dados.get("y", "")).replace(",", "."))
        except ValueError:
            return jsonify(erro="Informe X e Y como números."), 400
        if not (-LIMITE <= x <= LIMITE and -LIMITE <= y <= LIMITE):
            return jsonify(erro=f"X e Y devem estar entre -{LIMITE} e {LIMITE}."), 400
        nome_destino = f"({x:.2f}, {y:.2f})"
    else:
        return jsonify(erro="Escolha o destino."), 400

    usuario = str(dados.get("usuario", "")).strip()[:30] or "anonimo"

    tarefa = {
        "id": uuid.uuid4().hex[:8],
        "usuario": usuario,
        "carga": carga,
        "destino": nome_destino,
        "x": x,
        "y": y,
        "criado_em": datetime.now().isoformat(timespec="seconds"),
    }
    try:
        obter_produtor().send(TOPICO, tarefa).get(timeout=10)
    except KafkaError as erro:
        return jsonify(erro=f"Kafka indisponível: {erro}"), 503

    app.logger.info("Pedido %s de %s: carga %s -> %s", tarefa["id"], usuario, carga, nome_destino)
    return jsonify(tarefa)


BOTOES_ZONAS = "\n      ".join(
    f'<button type="button" class="opcao" data-destino="{chave}">{nome}</button>'
    for chave, (nome, _, _) in ZONAS.items()
)

PAGINA = """<!doctype html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Enxame Kafka - Pedido de transporte</title>
<style>
  :root { color-scheme: light dark; }
  body { font-family: system-ui, sans-serif; margin: 0 auto; padding: 16px; max-width: 480px; }
  h1 { font-size: 1.3rem; }
  label, h2 { display: block; font-size: 1rem; font-weight: 600; margin: 18px 0 8px; }
  input { width: 100%; box-sizing: border-box; font-size: 1.1rem; padding: 12px;
          border: 2px solid #888; border-radius: 10px; }
  .grade { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
  button { font-size: 1.1rem; padding: 16px 8px; border: 2px solid #888; border-radius: 12px;
           background: transparent; color: inherit; cursor: pointer; }
  button.ativo { background: #1a73e8; border-color: #1a73e8; color: #fff; }
  #coord { display: none; grid-template-columns: 1fr 1fr; gap: 10px; margin-top: 10px; }
  #coord.visivel { display: grid; }
  #enviar { width: 100%; margin-top: 22px; background: #188038; border-color: #188038;
            color: #fff; font-weight: 600; }
  #enviar:disabled { opacity: .6; }
  #msg { display: none; margin-top: 18px; padding: 14px; border-radius: 10px; font-size: 1.05rem; }
  #msg.ok { display: block; background: #e6f4ea; color: #0d652d; }
  #msg.erro { display: block; background: #fce8e6; color: #a50e0e; }
</style>
</head>
<body>
  <h1>🤖 Pedido de transporte</h1>

  <label for="usuario">Seu nome</label>
  <input type="text" id="usuario" maxlength="30" placeholder="ex.: ana" autocomplete="off">

  <h2>Carga</h2>
  <div class="grade">
    <button type="button" class="opcao" data-carga="A">Carga A<br>Cilindro</button>
    <button type="button" class="opcao" data-carga="B">Carga B<br>Caixa</button>
  </div>

  <h2>Destino</h2>
  <div class="grade">
      __ZONAS__
    <button type="button" class="opcao" data-destino="coord" style="grid-column: 1 / -1">Coordenadas X, Y</button>
  </div>
  <div id="coord">
    <input type="number" id="x" step="any" placeholder="X (-__LIMITE__ a __LIMITE__)">
    <input type="number" id="y" step="any" placeholder="Y (-__LIMITE__ a __LIMITE__)">
  </div>

  <button type="button" id="enviar">Enviar pedido</button>
  <div id="msg"></div>

<script>
  const campoNome = document.getElementById('usuario');
  const msg = document.getElementById('msg');
  const botaoEnviar = document.getElementById('enviar');
  let carga = null, destino = null;

  // Lembra o nome entre pedidos e entre recarregamentos da página
  try { campoNome.value = localStorage.getItem('usuario') || ''; } catch (e) {}

  function ligar(seletor, atributo, aoEscolher) {
    const botoes = document.querySelectorAll(seletor);
    botoes.forEach(b => b.addEventListener('click', () => {
      botoes.forEach(o => o.classList.remove('ativo'));
      b.classList.add('ativo');
      aoEscolher(b.dataset[atributo]);
    }));
  }
  ligar('[data-carga]', 'carga', v => { carga = v; });
  ligar('[data-destino]', 'destino', v => {
    destino = v;
    document.getElementById('coord').classList.toggle('visivel', v === 'coord');
  });

  function mostrar(tipo, texto) {
    msg.className = tipo;
    msg.textContent = texto;
    msg.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }

  botaoEnviar.addEventListener('click', async () => {
    if (!carga || !destino) { mostrar('erro', 'Escolha a carga e o destino.'); return; }
    const corpo = { usuario: campoNome.value.trim(), carga: carga, destino: destino };
    if (destino === 'coord') {
      corpo.x = document.getElementById('x').value;
      corpo.y = document.getElementById('y').value;
    }
    botaoEnviar.disabled = true;
    try {
      const resp = await fetch('/api/pedido', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(corpo)
      });
      const dados = await resp.json();
      if (resp.ok) {
        try { localStorage.setItem('usuario', dados.usuario); } catch (e) {}
        mostrar('ok', 'Pedido #' + dados.id + ' enviado: Carga ' + dados.carga + ' -> ' + dados.destino);
      } else {
        mostrar('erro', dados.erro || 'Falha ao enviar o pedido.');
      }
    } catch (e) {
      mostrar('erro', 'Sem conexão com o servidor.');
    } finally {
      botaoEnviar.disabled = false;
    }
  });
</script>
</body>
</html>
""".replace("__ZONAS__", BOTOES_ZONAS).replace("__LIMITE__", str(LIMITE))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, threaded=True)