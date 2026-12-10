;;; libtickdata-test.el --- Tests for libtickdata  -*- lexical-binding: t; -*-

;; Author: Daniel Nagy <danielnagy@posteo.de>
;; Maintainer: Daniel Nagy <danielnagy@posteo.de>
;; URL: https://github.com/nagy/libtickdata
;; SPDX-License-Identifier: AGPL-3.0-or-later

;;; Commentary:

;; ERT tests for the libtickdata library.  They drive the compiled dynamic
;; module, so they need the module path that the package build substitutes.

;;; Code:

(require 'ert)
(require 'libtickdata)

(defconst libtickdata-test-config
  (make-temp-file "tickdata-test" nil ".toml"
    "[sources.demo]\nkind = \"demo\"\nsymbol = \"TEST\"\ncount = 3\n")
  "Temporary config file with one demo source.")

(ert-deftest libtickdata-test-version-is-a-string ()
  (should (stringp (libtickdata-version))))

(ert-deftest libtickdata-test-sources-lists-the-configured-name ()
  (should (equal (libtickdata-sources libtickdata-test-config) '("demo"))))

(ert-deftest libtickdata-test-ticks-returns-plists ()
  (let ((ticks (libtickdata-ticks "demo" 2 libtickdata-test-config)))
    (should (= (length ticks) 2))
    (should (equal (plist-get (car ticks) :source) "demo"))
    (should (equal (plist-get (car ticks) :symbol) "TEST"))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car ticks) :timestamp)))
    (should (numberp (plist-get (car ticks) :price)))
    (should (numberp (plist-get (car ticks) :size)))))

(ert-deftest libtickdata-test-limit-stops-early ()
  (should (= (length (libtickdata-ticks "demo" 1 libtickdata-test-config)) 1)))

(ert-deftest libtickdata-test-bars-returns-plists ()
  (let ((bars (libtickdata-bars "demo" "1m" libtickdata-test-config)))
    (should (= (length bars) 1))
    (should (equal (plist-get (car bars) :source) "demo"))
    (should (equal (plist-get (car bars) :symbol) "TEST"))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car bars) :open-time)))
    (should (string-match-p "\\`[0-9]\\{4\\}-[0-9]\\{2\\}-[0-9]\\{2\\}T"
                            (plist-get (car bars) :close-time)))
    (should (stringp (plist-get (car bars) :open)))
    (should (= (plist-get (car bars) :ticks) 3))))

(ert-deftest libtickdata-test-bars-reject-a-bad-timeframe ()
  (let ((error (should-error (libtickdata-bars "demo" "1y" libtickdata-test-config)
                             :type 'libtickdata-error)))
    (should (string-match-p "invalid timeframe" (error-message-string error)))))

(ert-deftest libtickdata-test-unknown-source-signals ()
  (should-error (libtickdata-ticks "missing" nil libtickdata-test-config)
                :type 'libtickdata-error))

(ert-deftest libtickdata-test-unknown-source-keeps-the-message ()
  (let ((error (should-error (libtickdata-ticks "missing" nil libtickdata-test-config))))
    (should (string-match-p "unknown tick source" (error-message-string error)))))

(provide 'libtickdata-test)
;;; libtickdata-test.el ends here
