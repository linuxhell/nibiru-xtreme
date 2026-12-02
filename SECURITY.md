# Política de segurança / Security policy

## Português

### Como relatar uma vulnerabilidade

Não abra uma issue pública para falhas de segurança. Use o relato privado do GitHub:
**Security → Report a vulnerability** neste repositório. Descreva o que acontece, a versão
(`nibiru-xtreme --version`), o sistema operacional e, se possível, passos ou um arquivo/pacote
que reproduza o problema. Não inclua credenciais reais, segredos de RPC nem URLs com senha.

### O que consideramos vulnerabilidade

- travamento, corrupção de memória ou consumo ilimitado de memória/disco causado por dados
  recebidos da rede ou de arquivos (torrent, magnet, `server.met`, `nodes.dat`, respostas de
  servidores HTTP/FTP/SFTP);
- contornar a validação de TLS, a verificação de fingerprint SSH ou a autenticação do JSON-RPC;
- gravar fora da pasta de destino (travessia de caminho, nomes reservados, links simbólicos);
- vazamento de credenciais, tokens ou do conteúdo de URLs em logs, relatórios ou erros.

O servidor JSON-RPC escuta apenas em loopback IPv4 e deve ser protegido com um segredo
(`--secret-file`). Acesso de outro usuário local à mesma máquina com o segredo conhecido
não é, por si só, uma vulnerabilidade.

### Versões com suporte

Apenas a versão mais recente publicada recebe correções. O projeto está em fase alfa.

### Prazos

Este é um projeto mantido por uma pessoa, em tempo livre. Tentamos confirmar o recebimento
em até 7 dias e avisar quando houver correção publicada; não há prazo garantido.

## English

### Reporting a vulnerability

Please do not open a public issue for security problems. Use GitHub private reporting:
**Security → Report a vulnerability** in this repository. Include what happens, the version
(`nibiru-xtreme --version`), the operating system and, if possible, steps or a file/packet
that reproduces it. Never include real credentials, RPC secrets or URLs containing passwords.

### In scope

- crashes, memory corruption or unbounded memory/disk use triggered by network or file data
  (torrents, magnets, `server.met`, `nodes.dat`, HTTP/FTP/SFTP server responses);
- bypassing TLS validation, SSH fingerprint checks or JSON-RPC authentication;
- writing outside the destination folder (path traversal, reserved names, symlinks);
- leaking credentials, tokens or URL contents in logs, reports or errors.

The JSON-RPC server listens on IPv4 loopback only and should be protected with a secret
(`--secret-file`). Another local user who already knows the secret is not a vulnerability by
itself.

### Supported versions

Only the latest published release gets fixes. The project is alpha software.

### Timeline

One person maintains this project in their spare time. We aim to acknowledge reports within
7 days and to say when a fix is released; there is no guaranteed deadline.

## Dependency review — 2026-12-02 / Revisão de dependências

Esta branch atualiza as dependências com correções disponíveis, incluindo TLS,
SSH/SFTP, Tokio, URL e primitivas criptográficas. Os builds nativos de FTP e SFTP não dependem mais de `chrono`, sinalizado
como sem manutenção. O lockfile ainda contém `chrono` 0.4.45 via `russh-util`
0.52.0 exclusivamente para wasm32 (RUSTSEC-2026-0543), fora dos executáveis
Windows, Linux e macOS. Esse aviso também continua visível na auditoria.

**Pendência conhecida:** `librqbit-utp` 0.7.0 depende de `ringbuf` 0.4.8,
sinalizado por [RUSTSEC-2026-0293](https://rustsec.org/advisories/RUSTSEC-2026-0293).
O problema exige um elemento cujo destrutor (`Drop`) entre em pânico; o transporte
uTP inspecionado usa somente `SharedRb<Heap<u8>>`, sem destrutores de elementos.
Essa análise limita a aplicabilidade neste uso, mas não corrige a biblioteca.
A atualização do transporte para uma versão de `ringbuf` corrigida continua
pendente. O alerta permanece visível: não adicionamos uma exceção nem reduzimos
`cargo audit --deny warnings`.

This branch updates dependencies with available fixes, including TLS, SSH/SFTP,
Tokio, URL and cryptographic primitives. Native FTP and SFTP builds no longer depend on the unmaintained `chrono`
crate. The lockfile still contains `chrono` 0.4.45 through the wasm32-only
dependency of `russh-util` 0.52.0 (RUSTSEC-2026-0543), outside the Windows,
Linux and macOS executables. This warning also remains visible in the audit.

**Known outstanding advisory:** `librqbit-utp` 0.7.0 depends on `ringbuf` 0.4.8,
flagged by [RUSTSEC-2026-0293](https://rustsec.org/advisories/RUSTSEC-2026-0293).
The issue requires an element whose `Drop` implementation panics; the inspected
uTP transport uses only `SharedRb<Heap<u8>>`, without element destructors. This
limits applicability in this use, but does not fix the library. Updating the
transport to a patched `ringbuf` remains pending. The advisory stays visible:
we do not add an exception or relax `cargo audit --deny warnings`.
