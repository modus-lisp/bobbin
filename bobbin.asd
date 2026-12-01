;;;; bobbin.asd -- the org's one portable concurrency mechanism: actors and channels.
;;;;
;;;; Actors (SPAWN / SEND / RECEIVE / RECEIVE-IF / SELF / LINK / MONITOR), copying message
;;;; CHANNELs, and the OWNER LOOP (BOBBIN.OWNER: one thread owns some state and pumps), on modus's own actor runtime and message channels where they exist and on native
;;;; threads with a copying mailbox elsewhere (SBCL).  Messages are plain data, copied, never
;;;; shared, on every Lisp.  No dependencies beyond the SB-THREAD surface SBCL and modus share.

(defsystem "bobbin"
  :description "Actors and copying message channels: modus's actor runtime and channels where they
                exist, native threads and a locked queue of copies elsewhere."
  :version "0.1.0"
  :author "ynniv"
  :license "MIT"
  :serial t
  :components ((:module "src" :serial t
                :components ((:file "package")
                             (:file "plain")      ; what a message may be; the copy
                             (:file "channel")    ; CHANNEL: modus channel, or a queue of copies
                             (:file "actor")      ; actors on modus's runtime or on threads
                             (:file "owner"))))   ; the owner loop: pump, lanes, timers, OWNER-CALL
  :in-order-to ((test-op (test-op "bobbin/test"))))

(defsystem "bobbin/test"
  :description "bobbin's suite: bin/test (LISP=modus bin/test too)."
  :depends-on ("bobbin")
  :serial t
  :components ((:module "test" :serial t
                :components ((:file "package")
                             (:file "channel-test")
                             (:file "actor-test")
                             (:file "owner-test"))))
  ;; RUN returns NIL on a failure, and test-op ignores what PERFORM returns: signal.
  ;; STOP ends modus's actor runtime, if the suite started it, so the image can exit.
  :perform (test-op (o c)
             (unwind-protect
                  (unless (uiop:symbol-call '#:bobbin.test '#:run) (error "bobbin: test failures"))
               (uiop:symbol-call '#:bobbin '#:stop))))
