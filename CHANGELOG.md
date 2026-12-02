# Histórico de versões

Entradas detalhadas das versões 0.2.2 a 0.3.0, movidas do README. As notas da versão mais recente ficam em [RELEASE_NOTES.md](RELEASE_NOTES.md).

Versão 0.3.0: HTTP/3 automático com fallback para HTTP/2/1.1, aprendizado de conexões por origem, escrita assíncrona IOCP/io_uring quando disponível e retomada de blocos verificada com BLAKE3. Veja [implementação, testes e limites](docs/UPGRADE-2026-11-27.md).

A versão 0.2.8 aproveita o primeiro GET, respeita Retry-After em 429/503, aprende temporariamente limites por origem e recupera ranges interrompidos mantendo blocos concluídos. Reutiliza buffers e prepara arquivos esparsos no Windows. O slider de threads prevalece sobre o padrão por tamanho. Veja a [implementação, testes e limites](docs/HTTP-0.2.8.md) e a [auditoria do MDM](docs/MDM-AUDIT-2026-11-10.md).

A versão 0.2.7 elimina o teste descartável de um byte no início dos downloads HTTP segmentados e permite que conexões livres ajudem trechos já atribuídos. Mantém retomada validada e gravação direta no arquivo parcial. A [análise do IDM e comparação local](docs/IDM-ANALYSIS-2026-11-10.md) documenta os ganhos medidos e seus limites; não comprova superioridade geral sobre o IDM ou aceleração de torrent/ed2k.

A versão 0.2.6 corrige a resposta ao handshake ED2K de entrada: anuncia a porta TCP realmente aberta, inclusive quando foi escolhida uma porta alternativa, em vez de zero. A descoberta UPnP consulta os endereços IPv4 das interfaces locais e repete pacotes SSDP perdidos dentro de um único prazo. O status distingue conexões TCP aceitas de handshakes ED2K concluídos. Essas correções não garantem ID alto em qualquer rede; a confirmação continua sendo o ID retornado pelo servidor.

A versão 0.2.5 corrige a escolha automática da porta de peers: reserva UDP/uTP antes de abrir TCP no mesmo número. Se essa porta não puder ser usada por TCP, tenta outra com limite de tentativas e libera a reserva anterior. Portas explícitas continuam sendo respeitadas; uTP permanece habilitado. Isso corrige a inicialização que falhou com erro 10013 no CI Windows.

A versão 0.2.4 reduz a espera antes de baixar por HTTP/HTTPS: com uma conexão, começa pelo GET; em arquivos pequenos ou abaixo do tamanho mínimo de divisão, dispensa o teste de faixa que não seria usado. Mantém a verificação de retomada e o limite de threads. A melhora medida é de início e tempo total em uma [fixture local](benchmarks/http-startup-2026-11-06.md), sem promessa de maior velocidade contínua da Internet.

A versão 0.2.3 permite informar o nome exato do arquivo ou da pasta de conteúdo de um torrent por RPC (`dir` + `out`). Isso evita uma segunda pasta com o mesmo nome no ADM e mantém nomes reservados para evitar conflitos. O caminho continua limitado a um nome portável; sem `out`, o layout padrão permanece igual.

A versão 0.2.2 corrige nomes de torrents após truncamento, limita nomes Unicode por bytes e unidades UTF-16, distingue arquivos que diferem apenas em maiúsculas/minúsculas e impede colisões entre arquivo e diretório. ED2K e RPC HTTP recusam nomes não portáveis. `$` e apóstrofos legítimos são preservados. Web seeds continuam usando os nomes originais da rede. Veja a [auditoria de 27/10](docs/AUDIT-2026-10-27.md).
