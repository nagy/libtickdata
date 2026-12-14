{
  description = "One tick interface over configurable tick data sources";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    crane.url = "github:ipetkov/crane";
    treefmt-nix = {
      url = "github:numtide/treefmt-nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    # House Rust and Emacs build parts: crane wiring, workspace-member guard,
    # the melpaBuild/ERT/lint harness and the formatter settings live there.
    common.url = "github:nagy/common";
  };

  outputs =
    inputs@{
      self,
      flake-parts,
      crane,
      common,
      treefmt-nix,
      ...
    }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      imports = [
        treefmt-nix.flakeModule
        common.flakeModules.treefmt
        common.flakeModules.rust
        common.flakeModules.emacs
      ];

      # Elisp is arch-independent, but the dynamic module is not.
      systems = [ "x86_64-linux" ];

      perSystem =
        {
          pkgs,
          lib,
          config,
          ...
        }:
        let
          craneLib = crane.mkLib pkgs;

          /**
            Python interpreter the pyo3 crate builds against and the wheel
            targets. Both sides read it, so a check cannot import a wheel for
            a different ABI than the one the Rust build assumed.
          */
          python = pkgs.python3;

          # Manifest paths key the crane outputs; crane itself reads the
          # names, versions and descriptions from these files.
          members = {
            tickdata = ./crates/tickdata/Cargo.toml;
            tickdata-cli = ./crates/tickdata-cli/Cargo.toml;
            tickdata-py = ./crates/tickdata-py/Cargo.toml;
            tickdata-module = ./crates/tickdata-module/Cargo.toml;
          };

          # The members inherit the version from the virtual root manifest, so
          # read it there instead of asking crane for a single member's value.
          workspaceVersion = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;

          /**
            The importable wheel. `buildRustPackage` supplies the fetched
            cargo dependency set that maturin's `--offline` build needs; the
            crane artifacts cannot be reused because maturin enables the
            pyo3 `extension-module` feature for this invocation only.
          */
          wheel = pkgs.rustPlatform.buildRustPackage {
            pname = "tickdata";
            version = workspaceVersion;
            src = craneLib.cleanCargoSource ./.;
            cargoLock.lockFile = ./Cargo.lock;
            nativeBuildInputs = [
              pkgs.rustPlatform.maturinBuildHook
              python
              # `parquet` links the C zstd, whose build script asks pkg-config
              # for it and gives up when the command is absent.
              pkgs.pkg-config
            ];
            buildInputs = [ pkgs.zstd.dev ];
            buildAndTestSubdir = "crates/tickdata-py";
            PYO3_PYTHON = "${python}/bin/python3";
            # The cache keys carry the source this wheel was built from. Without
            # it build.rs finds no git metadata and every wheel of a version
            # shares one cache key. The nar hash moves with the content, dirty
            # or not.
            TICKDATA_GIT_REV = self.narHash;
            # The Rust checks already run this crate's tests; this derivation
            # only has to produce the wheel.
            doCheck = false;
            installPhase = ''
              mkdir -p $out/dist
              cp dist/*.whl $out/dist/
            '';
            meta.description = "Python wheel for tickdata";
          };
        in
        {
          nagy.rust = {
            enable = true;
            # The golden fixtures are data the CLI tests read at run time, and
            # crane's cargo filter keeps `*.rs`, manifests and directories only.
            # Handing in a filtered tree is the documented way to keep an asset.
            # The agent skill stays too, so the CLI package's postInstall can
            # find `skills/tickdata/SKILL.md` by its repository path.
            cleanSource = false;
            src = lib.cleanSourceWith {
              src = ./.;
              filter =
                path: type:
                craneLib.filterCargoSources path type
                || lib.hasInfix "/testdata/" path
                || (type == "directory" && (lib.hasSuffix "/skills" path || lib.hasInfix "/skills/" path))
                || (type == "regular" && lib.hasInfix "/skills/" path);
            };
            inherit craneLib;
            inherit members;
            primary = "tickdata-cli";
            bin = "tickdata";

            # pyo3's build script needs an interpreter to determine the ABI;
            # the env hook makes the choice explicit for every member.
            # `parquet` links the C zstd, so the build needs pkg-config and the
            # library it asks for.
            nativeBuildInputs = [
              python
              pkgs.pkg-config
              pkgs.installAgentSkills
            ];
            buildInputs = [ pkgs.zstd.dev ];
            env = {
              PYO3_PYTHON = "${python}/bin/python3";
              # The cache keys carry the source this build came from. A crane
              # build has no .git, so the flake supplies what build.rs would
              # have read; the nar hash also moves when the tree is dirty,
              # which the revision alone does not.
              TICKDATA_GIT_REV = self.narHash;
              # The skill ships from the CLI package only, installed by the
              # explicit postInstall below; keep the setup hook from scanning
              # every member's source tree.
              dontInstallAgentSkills = "1";
            };
            # The CLI package carries the agent skill under
            # share/skills/tickdata/tickdata/, so a consumer can link
            # /share/skills into its agent's skill directory. The hook provides
            # installSkill; the explicit call sets the base to the command name
            # instead of the crate name (`tickdata-cli`).
            postInstall = ''
              if [ "$pname" = "tickdata-cli" ]; then
                installSkill skills/tickdata tickdata
                chmod -R u+w "$out/share/skills/tickdata"
              fi
            '';
          };

          # The default crane output for a cdylib member is the bare shared
          # object. The Python deliverable is the wheel, so replace that one
          # output and leave the member's checks and docs in place.
          packages.tickdata-py = lib.mkForce wheel;

          # Importing from the wheel also proves the extension module name and
          # the Python-facing API, which no cargo test can check.
          checks.python-import =
            pkgs.runCommand "tickdata-python-import"
              {
                nativeBuildInputs = [
                  python
                  pkgs.unzip
                ];
                meta.description = "Python wheel import check";
              }
              ''
                mkdir -p $TMPDIR/site
                unzip -q ${wheel}/dist/*.whl -d $TMPDIR/site

                cat > $TMPDIR/config.toml <<'EOF'
                [sources.demo]
                kind = "demo"
                symbol = "PY"
                count = 1
                EOF

                cat > $TMPDIR/check.py <<'PY'
                import sys
                import tickdata

                config = sys.argv[1]
                assert tickdata.__version__ == "${workspaceVersion}", tickdata.__version__
                assert tickdata.sources(config) == ["demo"]
                tick = tickdata.ticks("demo", 1, config)[0]
                assert tick.symbol == "PY", tick.symbol
                assert tick.timestamp.endswith("Z"), tick.timestamp
                bar = tickdata.bars("demo", "1m", config)[0]
                assert bar.symbol == "PY", bar.symbol
                assert bar.open_time.endswith("Z"), bar.open_time
                assert isinstance(bar.open, str), bar.open
                assert bar.ticks == 1, bar.ticks
                # The check owns no store, so the extent has no entry to read.
                assert tickdata.extent("demo", "1m", config) is None
                PY

                # The check owns no store: aggregate instead of warning about one.
                TICKDATA_DISABLE_CACHE=1 PYTHONPATH=$TMPDIR/site \
                  ${python}/bin/python3 $TMPDIR/check.py $TMPDIR/config.toml
                touch $out
              '';

          # Both parts define `packages.default`: crane defaults to the primary
          # member, the Emacs part to the package. Name the CLI, so a bare
          # `nix build` matches `apps.default`.
          packages.default = config.packages.tickdata-cli;

          # Both parts define `devShells.default`. The Rust shell is the one
          # that also carries the treefmt wrapper, so it wins; the Emacs shell
          # stays reachable as `nix develop .#emacs`.
          devShells.default = config.devShells.rust;

          nagy.emacs = {
            enable = true;
            src = ./.;
            name = "tickdata";
            # The crane member of that name already publishes
            # `packages.tickdata', so the Elisp package takes the attribute
            # beside it and keeps its own name.
            attributeName = "tickdata-emacs";

            # The Elisp defaults to a placeholder so an uninstalled checkout
            # cannot silently load a stale module; bake the built store path
            # into the installed package.
            postPatch = ''
              substituteInPlace tickdata.el \
                --replace-fail "@TICKDATA_MODULE@" \
                  "${config.packages.tickdata-module}/lib/libtickdata_module.so"
            '';
          };
        };
    };
}
