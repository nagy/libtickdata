;;; tickdata-test.el --- Tests for tickdata  -*- lexical-binding: t; -*-

;; Author: Daniel Nagy <danielnagy@posteo.de>
;; Maintainer: Daniel Nagy <danielnagy@posteo.de>
;; URL: https://github.com/nagy/libtickdata
;; SPDX-License-Identifier: AGPL-3.0-or-later

;;; Commentary:

;; ERT tests for the tickdata library.  They drive the compiled dynamic
;; module, so they need the module path that the package build substitutes.

;;; Code:

(require 'ert)
(require 'tickdata)

(defconst tickdata-test-config
  (make-temp-file "tickdata-test" nil ".toml"
    "[sources.demo]\nkind = \"demo\"\nsymbol = \"TEST\"\ncount = 3\n")
  "Temporary config file with one demo source.")

(ert-deftest tickdata-test-version-is-a-string ()
  (should (stringp (tickdata-version))))

(ert-deftest tickdata-test-sources-lists-the-configured-name ()
  (should (equal (tickdata-sources tickdata-test-config) '("demo"))))

(ert-deftest tickdata-test-ticks-returns-plists ()
  (let ((ticks (tickdata-ticks "demo" 2 tickdata-test-config)))
    (should (= (length ticks) 2))
    (should (equal (plist-get (car ticks) :source) "demo"))
    (should (equal (plist-get (car ticks) :symbol) "TEST"))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car ticks) :timestamp)))
    (should (numberp (plist-get (car ticks) :price)))
    (should-not (plist-member (car ticks) :size))))

(ert-deftest tickdata-test-limit-stops-early ()
  (should (= (length (tickdata-ticks "demo" 1 tickdata-test-config)) 1)))

(ert-deftest tickdata-test-bars-returns-plists ()
  (let ((bars (tickdata-bars "demo" "1m" tickdata-test-config)))
    (should (= (length bars) 1))
    (should (equal (plist-get (car bars) :source) "demo"))
    (should (equal (plist-get (car bars) :symbol) "TEST"))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car bars) :open-time)))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car bars) :close-time)))
    (should (stringp (plist-get (car bars) :open)))
    (should (equal (plist-get (car bars) :volume) "0"))
    (should (= (plist-get (car bars) :ticks) 3))))

(ert-deftest tickdata-test-bars-extent-is-nil-without-a-cache ()
  (let ((previous (getenv "TICKDATA_DISABLE_CACHE")))
    (unwind-protect
        (progn
          (setenv "TICKDATA_DISABLE_CACHE" "1")
          (should (null (tickdata-bars-extent "demo" "1m" tickdata-test-config))))
      (setenv "TICKDATA_DISABLE_CACHE" previous))))

(ert-deftest tickdata-test-bars-extent-rejects-a-bad-timeframe ()
  (let ((error (should-error (tickdata-bars-extent "demo" "1y" tickdata-test-config)
                             :type 'tickdata-error)))
    (should (string-match-p "invalid timeframe" (error-message-string error)))))

(ert-deftest tickdata-test-bars-reject-a-bad-timeframe ()
  (let ((error (should-error (tickdata-bars "demo" "1y" tickdata-test-config)
                             :type 'tickdata-error)))
    (should (string-match-p "invalid timeframe" (error-message-string error)))))

(ert-deftest tickdata-test-unknown-source-signals ()
  (should-error (tickdata-ticks "missing" nil tickdata-test-config)
                :type 'tickdata-error))

(ert-deftest tickdata-test-unknown-source-keeps-the-message ()
  (let ((error (should-error (tickdata-ticks "missing" nil tickdata-test-config))))
    (should (string-match-p "unknown tick source" (error-message-string error)))))

(provide 'tickdata-test)
;;; tickdata-test.el ends here
