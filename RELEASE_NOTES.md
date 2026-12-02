# Nibiru Xtreme 0.3.2

## Português brasileiro

- Permite fornecer o segredo do JSON-RPC por `--secret-file` ou `NIBIRU_RPC_SECRET`, evitando passá-lo como argumento visível na lista de processos. O arquivo usa a primeira linha; fontes ambíguas ou arquivos vazios são recusados.
- Corrige a organização dos argumentos do subcomando `serve` para compilar com Clippy estrito no Windows, preservando a interface de linha de comando.
- Atualiza dependências de TLS, SSH/SFTP, FTP, Tokio, URL e criptografia. As atualizações corrigem sete das oito vulnerabilidades inicialmente apontadas pelo RustSec, além do aviso de rustix e versões removidas do índice.
- Inclui documentação em português brasileiro, inglês e chinês simplificado, política de segurança, auditoria automatizada e alvos de fuzzing. Os alvos de fuzzing não representam uma campanha de fuzzing concluída.

**Auditoria ainda com pendências:** `ringbuf` 0.4.8, via `librqbit-utp`, permanece apontado por RUSTSEC-2026-0293. O uso inspecionado armazena apenas `u8`, sem destrutores que possam entrar em pânico; isso limita a aplicabilidade, mas não corrige a biblioteca. `chrono` 0.4.45 permanece sem manutenção (RUSTSEC-2026-0543) no lockfile por uma dependência exclusiva de WebAssembly, ausente dos executáveis nativos. Nenhum alerta foi suprimido; a auditoria estrita continua reprovada. Veja SECURITY.md.

Metalink (espelhos/checksums) é a próxima prioridade; depois vêm AICH e source exchange ED2K. Esses recursos ainda não estão implementados. WebDAV completo e busca/publicação Kad ficam para uma etapa posterior. Este release não estabelece garantia de velocidade ou ausência de bugs.

## English

- Adds RPC secret loading through `--secret-file` or `NIBIRU_RPC_SECRET`, and preserves the CLI while fixing the Windows strict-Clippy build.
- Updates TLS, SSH/SFTP, FTP, Tokio, URL and cryptographic dependencies, fixing seven of the eight initially reported vulnerabilities.
- Adds multilingual documentation, security reporting guidance, dependency auditing and fuzzing targets. Fuzzing targets do not imply a completed fuzzing campaign.

**Outstanding audit findings:** RUSTSEC-2026-0293 (`ringbuf` via uTP; the inspected transport stores only `u8`) and RUSTSEC-2026-0543 (`chrono`, from a wasm32-only dependency, outside the native executables). Applicability analysis does not patch the library. No advisory exceptions were added; strict auditing still fails. See SECURITY.md.

Metalink, then ED2K AICH/source exchange, are priorities and are not implemented in this release. No universal performance or bug-free guarantee is made.

## 简体中文

- 新增通过 `--secret-file` 或 `NIBIRU_RPC_SECRET` 读取 RPC 密钥，修复 Windows 严格 Clippy 构建，同时保留命令行接口。
- 更新 TLS、SSH/SFTP、FTP、Tokio、URL 和加密依赖，修复最初报告的八项漏洞中的七项。
- 新增三种语言的文档、安全报告指南、依赖审计与模糊测试目标；测试目标不代表已完成模糊测试活动。

**审计仍有待处理项：** uTP 依赖的 `ringbuf`（RUSTSEC-2026-0293，检查到的缓冲区仅存储 `u8`），以及仅用于 wasm32、不包含在原生可执行文件中的 `chrono`（RUSTSEC-2026-0543）。适用性分析不能替代修复。未忽略任何公告，严格审计仍未通过。详见 SECURITY.md。

后续优先实现 Metalink，再实现 ED2K AICH 和源交换；本版本尚未提供这些功能。不保证普遍提速或完全没有缺陷。
