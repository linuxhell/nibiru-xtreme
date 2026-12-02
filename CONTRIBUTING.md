# Como contribuir / Contributing

## Português

Obrigado pelo interesse! Bugs, testes em redes reais e melhorias de documentação ajudam
tanto quanto código.

### Antes de abrir uma issue

- Rode `nibiru-xtreme --version` e informe a versão e o sistema operacional.
- Para problemas de desempenho, anexe o `nibiru-diagnose-report.txt` gerado por
  `nibiru-xtreme diagnose URL --dir PASTA`.
- Remova credenciais, segredos de RPC, cookies e partes privadas das URLs dos logs.
- Falhas de segurança **não** vão em issues públicas: veja [SECURITY.md](SECURITY.md).

### Preparar o ambiente

```sh
cargo build --locked
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
```

O `rust-toolchain.toml` fixa a versão do Rust. Os testes de interoperabilidade
(`tests/interop_*.py`, `tests/kad_amule.rs`) precisam de libtorrent 2.1.1 e aMule instalados;
sem eles, alguns testes são pulados — confira a saída. O CI roda tudo em Windows, Linux e
macOS.

### Pull requests

- Mantenha o PR pequeno e com um objetivo só; explique o problema e como testou.
- Inclua um teste que falhe sem a correção sempre que for viável.
- O núcleo proíbe `unsafe` (`#![forbid(unsafe_code)]`). Chamadas de plataforma ficam em
  `crates/nibiru-platform`.
- Mudanças de comportamento visíveis ao usuário entram no `CHANGELOG.md` e, se a versão
  mudar, em `RELEASE_NOTES.md`.
- Não afirme ganhos de desempenho ou compatibilidade sem medição e sem dizer os limites da
  medição, como a documentação existente faz.
- Parsers que leem dados da rede devem limitar tamanhos e profundidade. Se tocar em um deles,
  rode o alvo de `fuzz/` correspondente (veja `fuzz/README.md`).

Ao contribuir, você concorda que seu código seja distribuído sob a licença MIT do projeto.

## English

Thanks for your interest! Bug reports, tests on real networks and documentation fixes help as
much as code.

**Before opening an issue:** include `nibiru-xtreme --version` and your OS; for performance
problems attach `nibiru-diagnose-report.txt` from `nibiru-xtreme diagnose URL --dir FOLDER`;
strip credentials, RPC secrets and cookies from logs. Security issues must **not** be public;
see [SECURITY.md](SECURITY.md).

**Setup:** the four commands above (build, fmt, clippy, test). `rust-toolchain.toml` pins Rust.
Interoperability tests need libtorrent 2.1.1 and aMule installed and are skipped otherwise.

**Pull requests:** keep them small and focused, explain the problem and how you tested, add a
test that fails without the fix when possible, keep `unsafe` out of the core (platform calls
live in `crates/nibiru-platform`), record user-visible changes in `CHANGELOG.md`, do not claim
performance or compatibility gains without measurements and their limits, and bound sizes and
depth in parsers that read network data (run the matching `fuzz/` target when touching one).
By contributing you agree your code is distributed under the project's MIT license.
