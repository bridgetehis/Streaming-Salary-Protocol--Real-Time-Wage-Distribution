;; Streaming Salary Protocol - Real-Time Wage Distribution
;; Uses timestamp-based streaming for continuous salary payments

;; Constants
(define-constant contract-owner tx-sender)
(define-constant err-owner-only (err u100))
(define-constant err-not-found (err u101))
(define-constant err-unauthorized (err u102))
(define-constant err-already-exists (err u103))
(define-constant err-invalid-amount (err u104))
(define-constant err-insufficient-balance (err u105))
(define-constant err-stream-ended (err u106))
(define-constant err-stream-not-started (err u107))
(define-constant err-invalid-duration (err u108))
(define-constant err-transfer-failed (err u109))

;; Data Variables
(define-data-var stream-id-nonce uint u0)

;; Data Maps
(define-map streams
  uint
  {
    employer: principal,
    employee: principal,
    total-amount: uint,
    withdrawn-amount: uint,
    rate-per-second: uint,
    start-time: uint,
    end-time: uint,
    is-active: bool,
    deposited-amount: uint
  }
)

(define-map user-stream-ids
  principal
  (list 100 uint)
)

(define-map employer-stream-ids
  principal
  (list 100 uint)
)

;; Read-only functions

(define-read-only (get-stream (stream-id uint))
  (map-get? streams stream-id)
)

(define-read-only (get-user-streams (user principal))
  (default-to (list) (map-get? user-stream-ids user))
)

(define-read-only (get-employer-streams (employer principal))
  (default-to (list) (map-get? employer-stream-ids employer))
)

(define-read-only (calculate-withdrawable (stream-id uint) (current-time uint))
  (match (map-get? streams stream-id)
    stream
    (let
      (
        (elapsed-time (if (>= current-time (get start-time stream))
                        (if (> current-time (get end-time stream))
                          (- (get end-time stream) (get start-time stream))
                          (- current-time (get start-time stream)))
                        u0))
        (earned-amount (* elapsed-time (get rate-per-second stream)))
        (available-amount (- earned-amount (get withdrawn-amount stream)))
      )
      (ok {
        earned: earned-amount,
        withdrawn: (get withdrawn-amount stream),
        available: available-amount,
        total: (get total-amount stream),
        remaining: (- (get total-amount stream) earned-amount)
      })
    )
    err-not-found
  )
)

(define-read-only (get-stream-status (stream-id uint) (current-time uint))
  (match (map-get? streams stream-id)
    stream
    (ok {
      is-active: (get is-active stream),
      is-started: (>= current-time (get start-time stream)),
      is-ended: (>= current-time (get end-time stream)),
      progress-percent: (if (>= current-time (get start-time stream))
                          (/ (* (- current-time (get start-time stream)) u100)
                             (- (get end-time stream) (get start-time stream)))
                          u0)
    })
    err-not-found
  )
)

;; Private functions

(define-private (add-to-list (item uint) (lst (list 100 uint)))
  (unwrap-panic (as-max-len? (append lst item) u100))
)

;; Public functions

(define-public (create-stream
    (employee principal)
    (total-amount uint)
    (start-time uint)
    (duration uint))
  (let
    (
      (stream-id (var-get stream-id-nonce))
      (end-time (+ start-time duration))
      (rate-per-second (/ total-amount duration))
    )
    (asserts! (> total-amount u0) err-invalid-amount)
    (asserts! (> duration u0) err-invalid-duration)
    (asserts! (not (is-eq tx-sender employee)) err-unauthorized)
    
    ;; Transfer funds from employer to contract
    (try! (stx-transfer? total-amount tx-sender (as-contract tx-sender)))
    
    ;; Create stream record
    (map-set streams stream-id {
      employer: tx-sender,
      employee: employee,
      total-amount: total-amount,
      withdrawn-amount: u0,
      rate-per-second: rate-per-second,
      start-time: start-time,
      end-time: end-time,
      is-active: true,
      deposited-amount: total-amount
    })
    
    ;; Update user stream lists
    (map-set user-stream-ids employee 
      (add-to-list stream-id (get-user-streams employee)))
    (map-set employer-stream-ids tx-sender 
      (add-to-list stream-id (get-employer-streams tx-sender)))
    
    ;; Increment nonce
    (var-set stream-id-nonce (+ stream-id u1))
    
    (ok stream-id)
  )
)

(define-public (withdraw-from-stream (stream-id uint) (current-time uint))
  (let
    (
      (stream (unwrap! (map-get? streams stream-id) err-not-found))
      (withdrawable-data (unwrap! (calculate-withdrawable stream-id current-time) err-not-found))
      (available-amount (get available withdrawable-data))
    )
    (asserts! (is-eq tx-sender (get employee stream)) err-unauthorized)
    (asserts! (get is-active stream) err-stream-ended)
    (asserts! (>= current-time (get start-time stream)) err-stream-not-started)
    (asserts! (> available-amount u0) err-insufficient-balance)
    
    ;; Transfer available amount to employee
    (try! (as-contract (stx-transfer? available-amount tx-sender (get employee stream))))
    
    ;; Update withdrawn amount
    (map-set streams stream-id
      (merge stream {
        withdrawn-amount: (+ (get withdrawn-amount stream) available-amount)
      })
    )
    
    (ok available-amount)
  )
)

(define-public (cancel-stream (stream-id uint) (current-time uint))
  (let
    (
      (stream (unwrap! (map-get? streams stream-id) err-not-found))
      (withdrawable-data (unwrap! (calculate-withdrawable stream-id current-time) err-not-found))
      (available-to-employee (get available withdrawable-data))
      (remaining-to-employer (get remaining withdrawable-data))
    )
    (asserts! (is-eq tx-sender (get employer stream)) err-unauthorized)
    (asserts! (get is-active stream) err-stream-ended)
    
    ;; Transfer available amount to employee if any
    (if (> available-to-employee u0)
      (try! (as-contract (stx-transfer? available-to-employee tx-sender (get employee stream))))
      true
    )
    
    ;; Return remaining to employer
    (if (> remaining-to-employer u0)
      (try! (as-contract (stx-transfer? remaining-to-employer tx-sender (get employer stream))))
      true
    )
    
    ;; Mark stream as inactive
    (map-set streams stream-id
      (merge stream {
        is-active: false,
        withdrawn-amount: (get earned withdrawable-data)
      })
    )
    
    (ok {
      returned-to-employer: remaining-to-employer,
      sent-to-employee: available-to-employee
    })
  )
)

(define-public (top-up-stream (stream-id uint) (additional-amount uint))
  (let
    (
      (stream (unwrap! (map-get? streams stream-id) err-not-found))
    )
    (asserts! (is-eq tx-sender (get employer stream)) err-unauthorized)
    (asserts! (get is-active stream) err-stream-ended)
    (asserts! (> additional-amount u0) err-invalid-amount)
    
    ;; Transfer additional funds
    (try! (stx-transfer? additional-amount tx-sender (as-contract tx-sender)))
    
    ;; Update stream
    (map-set streams stream-id
      (merge stream {
        deposited-amount: (+ (get deposited-amount stream) additional-amount)
      })
    )
    
    (ok true)
  )
)

(define-public (extend-stream (stream-id uint) (additional-duration uint))
  (let
    (
      (stream (unwrap! (map-get? streams stream-id) err-not-found))
      (new-end-time (+ (get end-time stream) additional-duration))
      (new-total-duration (- new-end-time (get start-time stream)))
      (new-rate (/ (get total-amount stream) new-total-duration))
    )
    (asserts! (is-eq tx-sender (get employer stream)) err-unauthorized)
    (asserts! (get is-active stream) err-stream-ended)
    (asserts! (> additional-duration u0) err-invalid-duration)
    
    ;; Update stream with new end time and rate
    (map-set streams stream-id
      (merge stream {
        end-time: new-end-time,
        rate-per-second: new-rate
      })
    )
    
    (ok new-end-time)
  )
)

;; Initialize
(begin
  (var-set stream-id-nonce u0)
)