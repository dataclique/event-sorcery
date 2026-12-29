{
  mkDerivation,
  async,
  base,
  bytestring,
  cborg,
  conduit,
  criterion,
  deepseq,
  event_sorcery_ffi,
  hspec,
  QuickCheck,
  hspec-discover,
  lib,
  linear-base,
  text,
  transformers,
  ulid,
}:
mkDerivation {
  pname = "event-sorcery";
  version = "0.4.0.0";
  src = bindings/haskell;
  libraryHaskellDepends = [
    async
    base
    bytestring
    cborg
    conduit
    linear-base
    text
    transformers
    ulid
  ];
  librarySystemDepends = [ event_sorcery_ffi ];
  testHaskellDepends = [
    async
    base
    bytestring
    conduit
    hspec
    QuickCheck
    linear-base
    text
    transformers
  ];
  testToolDepends = [ hspec-discover ];
  postCheck = ''
    cat > StreamKeyRole.hs <<'EOF'
    module StreamKeyRole where
    import Data.Coerce (coerce)
    import Event.Sorcery.Stream (StreamKey)
    data Ticket = Ticket
    data Account = Account
    changeEntity :: StreamKey Ticket -> StreamKey Account
    changeEntity = coerce
    EOF
    unit=$(ghc-pkg --package-db=dist/package.conf.inplace find-module Event.Sorcery.Stream --simple-output --show-unit-ids)
    if ghc -fno-code -package-db "$TMPDIR"/*/package.conf.d -package-db dist/package.conf.inplace \
      -package-id "$unit" StreamKeyRole.hs > role.log 2>&1; then
      echo 'StreamKey permits coercion between different entities' >&2
      exit 1
    fi
    if ! grep -q 'arising from a use of .*coerce' role.log ||
       ! grep -Eq 'match type .*Ticket.* with .*Account|match type .*Account.* with .*Ticket' role.log; then
      cat role.log >&2
      exit 1
    fi
  '';
  benchmarkHaskellDepends = [
    base
    bytestring
    criterion
    deepseq
    linear-base
    text
  ];
  homepage = "https://github.com/dataclique/event-sorcery";
  description = "Type-driven event sourcing over the event-sorcery engine";
  license = lib.meta.getLicenseFromSpdxId "MIT";
}
