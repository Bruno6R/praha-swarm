# PrahaSwarm

Sistema distribuído para a coordenação de transporte cooperativo para enxame de robôs simulados, desenvolvido para a disciplina de Sistemas Distribuídos *(Bacharelado em Sistemas de Informação — IFNMG Campus Januária)*.

Múltiplos usuários enviam pedidos de transporte de carga simultaneamente por uma interface. Os pedidos são enfileirados com persistência no **Apache Kafka**, traduzidos por uma ponte assíncrona para o **ROS2** e executados em tempo real por um enxame de robôs autônomos no simulador 3D **ARGoS3**.

*Desenvolvido com apoio de IA (Inteligência Artificial) Gemini Neon e Claude Sonnet.*

## Funcionalidades

* **Interface Web responsiva:** Seleção de carga (Cilindro A ou Caixa B), zonas predefinidas (Norte, Sul, Leste, Oeste) ou coordenadas livres $(X, Y)$.

* **Fila persistente e desacoplada:** Pedidos continuam sendo recebidos e gravados em disco no Kafka mesmo que o simulador esteja pausado ou a ponte reinicie.

* **Entrega confiável:** A ponte só confirma o *offset* no Kafka após receber a confirmação física de entrega do ARGoS. Reenvios duplicados são filtrados pelo simulador por meio do ID único da missão.

* **Coordenação cooperativa em 3D:** Seleção automática dos 3 robôs mais próximos da carga ao redor do objeto e transporte conjunto da carga.

## Arquitetura do Sistema

O sistema é dividido em quatro camadas implementadas no docker:

```text
[Navegador] --(HTTP)--> [Produtor (Flask / CLI)] --(JSON / TCP)--> [Kafka] --(poll / commit)--> [Ponte ROS2] <--(DDS / tópicos)--> [ARGoS3 (C++ / Lua)]

```

1. **Produtores (`web.py` ou `usuario.py`):** Validam as entradas do usuário, geram identificadores únicos e publicam eventos JSON no tópico `tarefas-transporte`.

2. **Camada de Mensageria (Apache Kafka):** Persiste o histórico de pedidos no Docker e gerencia o progresso de leitura.

3. **Ponte de Integração (`ponte_kafka.py`):** Conecta o modelo *pull* persistente do Kafka ao modelo *push* em tempo real do ROS2. Lê uma missão por vez, converte o JSON em string, reenvia periodicamente a cada 5 segundos caso o simulador ainda não esteja pronto e descarta mensagens indesejadas para não travar a fila.

4. **Execução Simulada (ARGoS3):** Uma *Loop Function* em C++ embute um nó ROS2 acionado de forma não bloqueante a cada passo da simulação, utilizando estados diferentes (OCIOSO, APROXIMANDO, TRANSPORTANDO) para a interação entre os robôs.

### Garantias e Transparência 

* **Transparência de localização:** Os clientes desconhecem em qual host ou contêiner a ponte ROS2 e o simulador ARGoS estão executando, interagindo apenas com o tópico lógico `tarefas-transporte`.

* **Comunicação assíncrona com persistência:** Produtores e consumidores não precisam estar ativos ao mesmo tempo. Pedidos enviados enquanto o simulador está pausado ou reiniciando ficam gravados em disco no Kafka até serem processados.

* **Tolerância a falhas:** Uma queda da ponte no meio do transporte não perde o pedido. Ao reiniciar, o Kafka reentrega a missão. Se o ARGoS já a concluiu, consulta seu registro de IDs concluídos e reconfirma sem enviar a missão novamente aos robôs.

* **Transparência de acesso e concorrência:** Vários clientes acessam a interface Web simultaneamente, sem disputar diretamente os recursos do simulador.

## Simplificação do sistema

O projeto utiliza simplificações com o objetivo de demonstrar de maneira mais clara a arquitetura utilizada. 

Ao invés de utilizar física real de sensoreamento e movimentação de robôs, o projeto utiliza a função `MoveTo` para movimentar o robô na direção desejada, verificando se existe, ou não, algo na trajetória do robô.

Além disso, não foram implementadas funções de segurança, visto que o foco do projeto é a arquitetura do sistema.

## Tecnologias Utilizadas

* **Mensageria:** Apache Kafka (modo KRaft) e `kafka-python 2.0.2`
* **Robótica e Simulação:** ROS2 Humble (`rclpy` e `rclcpp`), ARGoS3 (motor físico `dynamics2d` + visualização `qt-opengl`), C++17, CMake e Lua
* **Interface Web e CLI:** Python 3.10, Flask 3.0.3, HTML5, CSS3 e JavaScript (Fetch API)
* **Infraestrutura:** Docker e Docker Compose (compilação C++ incremental em volume persistente e suporte gráfico X11)

## Como Executar Localmente

**Requisitos:** Docker, Docker Compose (v2) e ambiente gráfico X11 (Linux nativo ou Windows com WSL2 + WSLg).

```bash
git clone https://github.com/Bruno6R/praha-swarm.git
cd praha-swarm

# Em Linux nativo, libere o acesso à interface gráfica X11 (1x por sessão):
xhost +local:docker

# Primeira execução (constrói as imagens, compila o C++ e sobe tudo):
docker compose up --build

```

Nas execuções seguintes, basta rodar `docker compose up` (ou `docker compose up -d` para rodar em segundo plano). 

### Enviando Pedidos

* **Interface Web (neste computador):** abra `http://localhost:8080` no navegador.
* **Interface Web (celular na mesma rede Wi-Fi):** descubra o IP privado do computador e acesse `http://<IP>:8080`:
  * **Ubuntu:** `ip -4 route get 1.1.1.1 | grep -oP 'src \K\S+'` (se o firewall estiver ativo, libere com `sudo ufw allow 8080/tcp`).
* **Modo CLI (opcional, em outro terminal):**

```bash
docker compose run --rm usuario ana

```


## Estrutura do Projeto

| Arquivo / Pasta | Responsabilidade |
| --- | --- |
| `docker-compose.yml` | Orquestra `kafka`, `kafka-init`, `ponte-ros2`, `argos`, `web` e o perfil opcional `usuario`, além dos volumes persistentes. |
| `docker/Dockerfile.ros2-argos` | Imagem base com ROS2 Humble, ARGoS3 compilado do fonte e bibliotecas Python/C++. |
| `docker/Dockerfile.usuario` | Imagem enxuta Python 3.10 com `kafka-python` e `flask` compartilhada pela Web e pelo CLI. |
| `usuario/web.py` | Servidor Flask (`GET /` e `POST /api/pedido`) com interface HTML/CSS/JS embutida e produtor Kafka com `Lock`. |
| `usuario/usuario.py` | Cliente interativo de terminal para envio de pedidos no mesmo formato JSON. |
| `ros2/ponte_kafka.py` | Nó ROS2 que consome do Kafka, traduz o contrato para o ROS2, gerencia reenvios e realiza `commit` manual. |
| `argos/enxame.argos` | Definição XML da arena ($6 \times 6\text{ m}$), 5 robôs (`fb0`–`fb4`), cargas (`carga_A` e `carga_B`), física 2D e câmera 3D. |
| `argos/parado.lua` | Controlador Lua minimalista anexado aos robôs, mantendo as rodas paradas enquanto a *Loop Function* coordena o movimento. |
| `argos/CMakeLists.txt` | Receita de compilação da biblioteca compartilhada `libenxame_loop_functions.so` integrando ARGoS3 e `rclcpp`. |
| `argos/enxame_loop_functions.cpp` | Núcleo C++ com nó ROS2 `argos_enxame`, máquina de estados, formação em slots, desvio de colisão e controle de idempotência. |

## Contratos de Comunicação e API

### API HTTP (Interface Web)

| Método | Endpoint | Descrição | Retornos |
| --- | --- | --- | --- |
| `GET` | `/` | Entrega a página Web completa (HTML/CSS/JS) | `200 OK` |
| `POST` | `/api/pedido` | Valida carga/destino e publica a tarefa no Kafka | `200 OK` (JSON da tarefa), `400` (entrada inválida), `503` (Kafka indisponível) |

### Mensagens entre Camadas

| Canal / Tópico | Camada | Produtor $\rightarrow$ Consumidor | Formato e Conteúdo |
| --- | --- | --- | --- |
| `tarefas-transporte` | Kafka | `web.py` / `usuario.py` $\rightarrow$ `ponte_kafka.py` | JSON UTF-8: `id`, `usuario`, `carga` (`A`/`B`), `destino`, `x`, `y`, `criado_em` |
| `/missao_transporte` | ROS2 | `ponte_kafka.py` $\rightarrow$ `argos_enxame` | `std_msgs/String`: `id\|carga\|x\|y` (ex.: `a4f9c12b\|A\|0.000\|2.000`) |
| `/missao_concluida` | ROS2 | `argos_enxame` $\rightarrow$ `ponte_kafka.py` | `std_msgs/String`: `id` da missão finalizada |

## Licença

Este projeto está licenciado sob a [GNU Affero General Public License v3.0 (AGPL-3.0)](LICENSE).