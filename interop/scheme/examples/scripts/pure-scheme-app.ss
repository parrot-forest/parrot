;; Pure Scheme Parrot Actor App (Zero Rust code required!)
;; Run via:
;;   cargo run --bin parrot-scheme-host -- --entry examples/scripts/pure-scheme-app.ss --mode shared --deliver '21'

(import (rnrs) (parrot actor))

(define calls 0)

(define (actor-started!)
  (set! calls 0))

(define (handle-message x)
  (set! calls (+ calls 1))
  (let ((me (actor-self)))
    (list (list "actor" (actor-path me))
          (list "local" (actor-local? me))
          (list "call" calls)
          (list "doubled" (* x 2)))))

(define (actor-stopped!)
  #t)
