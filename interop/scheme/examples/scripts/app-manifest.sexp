;; Declarative L0 .sexp manifest for parrot-scheme-host / Mode A SchemeComponentHost
((name . "greeter-svc")
 (path . "/user/greeter-svc")
 (mode . "shared")
 (security . "trusted")
 (timeoutMs . 3000)
 (source . "(import (rnrs) (parrot actor)) (define (handle-message who) (string-append \"hello, \" who \"!\"))"))
