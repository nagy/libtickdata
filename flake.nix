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
          baseCraneLib = crane.mkLib pkgs;

          # The source identity feeds `program_id` and every cache key. Inject it
          # only on derivations that compile the workspace, never in the shared
          # `nagy.rust.env`: a changing env var there would change the dependency
          # derivations on every source edit and force cargo to rebuild the graph.
          sourceIdentity = self.narHash;
          withSourceIdentity =
            drv:
            drv.overrideAttrs (_: {
              TICKDATA_GIT_REV = sourceIdentity;
            });
          craneLib = baseCraneLib.overrideScope (
            _final: prev: {
              buildPackage = args: withSourceIdentity (prev.buildPackage args);
              cargoClippy = args: withSourceIdentity (prev.cargoClippy args);
              cargoDoc = args: withSourceIdentity (prev.cargoDoc args);
              cargoDocTest = args: withSourceIdentity (prev.cargoDocTest args);
              cargoTest = args: withSourceIdentity (prev.cargoTest args);
            }
          );

          # Manifest paths key the crane outputs; crane itself reads the
          # names, versions and descriptions from these files.
          members = {
            tickdata = ./crates/tickdata/Cargo.toml;
            tickdata-cli = ./crates/tickdata-cli/Cargo.toml;
            tickdata-module = ./crates/tickdata-module/Cargo.toml;
          };
        in
        {
          nagy.rust = {
            enable = true;
            # The golden fixtures are data the CLI tests read at run time, and
            # crane's cargo filter keeps `*.rs`, manifests and directories only.
            # Handing in a filtered tree is the documented way to keep an asset.
            # The agent skill stays too, so the installAgentSkills hook can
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
            # Workspace checks read cargoToml for the root manifest; pin it to
            # the flake path instead of a file under the filtered source store,
            # whose hash moves on every edit and would rebuild the shared dev
            # dependency derivation even though its dummy source is unchanged.
            cargoToml = ./Cargo.toml;
            primary = "tickdata-cli";
            bin = "tickdata";
            # The workspace checks run the suite once in the dev profile; the
            # package only builds the binary.
            testInPackage = false;

            # `parquet` links the C zstd, so the build needs pkg-config and the
            # library it asks for.
            nativeBuildInputs = [
              pkgs.pkg-config
              pkgs.installAgentSkills
              pkgs.installShellFiles
            ];
            buildInputs = [ pkgs.zstd.dev ];
            postInstall = ''
              if [ "$pname" = "tickdata-cli" ]; then
                installShellCompletion --cmd tickdata \
                  --bash <($out/bin/tickdata completions bash) \
                  --zsh <($out/bin/tickdata completions zsh)
              fi
            '';
          };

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
