;;; tickdata.el --- Query configurable tick data sources  -*- lexical-binding: t; -*-

;; Author: Daniel Nagy <danielnagy@posteo.de>
;; Maintainer: Daniel Nagy <danielnagy@posteo.de>
;; Version: 0.1.0
;; Package-Requires: ((emacs "31.1"))
;; Keywords: data
;; URL: https://github.com/nagy/libtickdata
;; SPDX-License-Identifier: AGPL-3.0-or-later

;; This file is part of tickdata.
;;
;; tickdata is free software: you can redistribute it and/or modify it under
;; the terms of the GNU Affero General Public License as published by the Free
;; Software Foundation, either version 3 of the License, or (at your option)
;; any later version.
;;
;; tickdata is distributed in the hope that it will be useful, but WITHOUT ANY
;; WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
;; FOR A PARTICULAR PURPOSE.  See the GNU Affero General Public License for
;; more details.
;;
;; You should have received a copy of the GNU Affero General Public License
;; along with tickdata.  If not, see <https://www.gnu.org/licenses/>.

;;; Commentary:

;; Library, not a mode.  The package loads a compiled Rust dynamic module and
;; returns the configured tick sources, the OHLCV bars they aggregate into, and
;; the cached edges of a series, as Lisp data.  Configuration is shared
;; with the `tickdata' command and the Python bindings: a TOML file plus
;; TICKDATA_* environment variables.
;;
;; The module is built by the project's Nix flake:
;;
;;     nix build .#tickdata-module
;;
;; The installed package carries that store path.  When hacking on the Rust
;; side, point `tickdata-module-file' or TICKDATA_MODULE_FILE at a fresh build.

;;; Code:

(declare-function tickdata-module-sources "ext:tickdata-module" (&optional config))
(declare-function tickdata-module-ticks "ext:tickdata-module" (source &optional limit config))
(declare-function tickdata-module-bars "ext:tickdata-module" (source &optional timeframe config))
(declare-function tickdata-module-bars-extent "ext:tickdata-module" (source &optional timeframe config))
(declare-function tickdata-module-version "ext:tickdata-module" ())

(defgroup tickdata nil
  "Query configurable tick data sources."
  :group 'data
  :prefix "tickdata-")

(define-error 'tickdata-error "Tickdata error")

(defcustom tickdata-module-file "@TICKDATA_MODULE@"
  "File name of the compiled tickdata dynamic module.
The installed package sets this to the module built by its flake.  The
TICKDATA_MODULE_FILE environment variable takes precedence, which is the
convenient way to run an uninstalled module while hacking on the Rust side."
  :type 'file
  :group 'tickdata)

(defcustom tickdata-config-file nil
  "TOML file holding the tick source definitions.
When nil, the Rust library resolves the file from TICKDATA_CONFIG, then
$XDG_CONFIG_HOME/tickdata/config.toml, then ~/.config/tickdata/config.toml.
The TICKDATA_* environment variables are applied on top of the file either
way."
  :type '(choice (const :tag "Resolve automatically" nil) file)
  :group 'tickdata)

(defun tickdata--config (config)
  "Return CONFIG when non-nil, else `tickdata-config-file'."
  (or config tickdata-config-file))

(defun tickdata--module-path ()
  "Return the dynamic module file to load, or nil when none is configured."
  (or (getenv "TICKDATA_MODULE_FILE")
      (and (stringp tickdata-module-file)
           (not (string-empty-p tickdata-module-file))
           tickdata-module-file)))

(defun tickdata--ensure-module ()
  "Load the dynamic module unless it is already loaded."
  (unless (featurep 'tickdata-module)
    (let ((file (tickdata--module-path)))
      (unless (and file (file-exists-p file))
        (signal 'tickdata-error
                (list (format "Tickdata dynamic module not found: %s"
                              (or file "no path configured")))))
      (module-load file))))

(defun tickdata--call (function &rest arguments)
  "Call module FUNCTION with ARGUMENTS.
Loads the module first and re-signals every failure as `tickdata-error'."
  (condition-case error
      (progn
        (tickdata--ensure-module)
        (apply function arguments))
    (error
     (signal 'tickdata-error (list (error-message-string error))))))

(defun tickdata-sources (&optional config)
  "Return the names of the configured tick sources.
CONFIG names a TOML file; when nil, `tickdata-config-file' and the automatic
lookup apply.  Signals `tickdata-error' when the module cannot be loaded or
the configuration cannot be read."
  (tickdata--call #'tickdata-module-sources (tickdata--config config)))

(defun tickdata-ticks (source &optional limit config)
  "Return ticks from SOURCE as a list of property lists.
Each property list has the keys `:source', `:symbol', `:timestamp', `:price',
`:size' and `:side'; the timestamp is an RFC 3339 string, and `:side' is
\"buy\", \"sell\" or nil when the source names none.

LIMIT stops after that many ticks, or returns every remaining tick when nil.
CONFIG names a TOML file; when nil, `tickdata-config-file' and the automatic
lookup apply.  Signals `tickdata-error' on a configuration or source failure."
  (tickdata--call #'tickdata-module-ticks source limit (tickdata--config config)))

(defun tickdata-bars (source timeframe &optional config)
  "Return bars from SOURCE at TIMEFRAME as a list of property lists.
TIMEFRAME is a count and a unit (\"30s\", \"1m\", \"5m\", \"1h\", \"4h\", \"1d\",
\"1w\"), or a label such as \"M15\" or \"H1\".

Each property list has the keys `:source', `:symbol', `:open-time',
`:close-time', `:open', `:high', `:low', `:close', `:volume' and `:ticks'.
The times are RFC 3339 strings and the decimal fields are strings, so a price
stays exact; trailing zeros are trimmed.

CONFIG names a TOML file; when nil, `tickdata-config-file' and the automatic
lookup apply.  Signals `tickdata-error' on a configuration, timeframe, or
source failure."
  (tickdata--call #'tickdata-module-bars source timeframe (tickdata--config config)))

(defun tickdata-bars-extent (source timeframe &optional config)
  "Return the cached open and close instants of SOURCE at TIMEFRAME.
TIMEFRAME is a count and a unit: \"30s\", \"1m\", \"5m\", \"1h\", \"4h\",
\"1d\", \"1w\", or a label such as \"M15\" or \"H1\".

The value is a property list with `:source', `:open-time' and `:close-time',
or nil when no cached series exists.  This reads the cache only; run
`tickdata-bars' first to populate it.  CONFIG names a TOML file; when nil,
`tickdata-config-file' and the automatic lookup apply.  Signals
`tickdata-error' on a configuration or timeframe failure."
  (tickdata--call #'tickdata-module-bars-extent source timeframe (tickdata--config config)))

(defun tickdata-version ()
  "Return the version of the loaded Rust module."
  (tickdata--call #'tickdata-module-version))

(provide 'tickdata)
;;; tickdata.el ends here
