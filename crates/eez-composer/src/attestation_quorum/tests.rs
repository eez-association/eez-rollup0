use std::sync::atomic::{AtomicBool, Ordering};

use alloy_primitives::{Signature, U256};
use alloy_provider::{ProviderBuilder, mock::Asserter};
use alloy_sol_types::SolValue;
use async_trait::async_trait;
use eez_protocol::{
    EcdsaProofSigner,
    public_inputs::{public_inputs_hashes, public_inputs_hashes_with_context},
};
use eez_prover::ActionableProverFailure;
use eez_timing::TokioClock;

use super::*;

/// How a scripted attester answers.
#[derive(Debug, Clone, Copy)]
enum Answer {
    /// A valid proof over the digest of the batch it was asked to prove.
    Sign,
    /// A failure returned by the prover.
    Fail(fn() -> ProverError),
    /// A prover that panics.
    Panic,
    /// A prevalidation exchange that remains pending until cancelled.
    Pending,
}

/// A prover that answers once after `delay`, recording the request it saw.
#[derive(Debug)]
struct ScriptedAttester {
    key: EcdsaProofSigner,
    delay: Duration,
    answer: Answer,
    seen: Mutex<Option<ProvingContext>>,
    hash_attempts: Mutex<Vec<Arc<[B256]>>>,
    prevalidated: Mutex<Option<(u64, ProvingAnchor, B256)>>,
    prevalidation_dropped: AtomicBool,
    finished: AtomicBool,
}

impl ScriptedAttester {
    fn new(key_byte: u8, delay_ms: u64, answer: Answer) -> Arc<Self> {
        Arc::new(Self {
            key: EcdsaProofSigner::from_private_key(B256::repeat_byte(key_byte)).unwrap(),
            delay: Duration::from_millis(delay_ms),
            answer,
            seen: Mutex::new(None),
            hash_attempts: Mutex::new(Vec::new()),
            prevalidated: Mutex::new(None),
            prevalidation_dropped: AtomicBool::new(false),
            finished: AtomicBool::new(false),
        })
    }

    fn sign(&self, digest: B256) -> Bytes {
        self.key.sign_prehash(digest).unwrap()
    }
}

#[async_trait]
impl Prover for ScriptedAttester {
    async fn prevalidate(
        &self,
        rollup_id: u64,
        anchor: ProvingAnchor,
        block: BlockWitness,
    ) -> Result<(), ProverError> {
        *self.prevalidated.lock().unwrap() = Some((rollup_id, anchor, block.hash));
        match self.answer {
            Answer::Fail(error) => Err(error()),
            Answer::Panic => panic!("attester prevalidation crashed"),
            Answer::Pending => {
                let _drop = PrevalidationDrop(&self.prevalidation_dropped);
                std::future::pending().await
            }
            _ => Ok(()),
        }
    }

    async fn prove_preparing(
        &self,
        ctx: ProvingContext,
        preparation: eez_prover::WindowPreparation<'_>,
    ) -> Result<Bytes, ProverError> {
        if let Some(mut receiver) = preparation.blob_hashes.cloned() {
            let hashes = receiver
                .wait_for(Option::is_some)
                .await
                .unwrap()
                .clone()
                .unwrap();
            let mut attempts = self.hash_attempts.lock().unwrap();
            attempts.push(hashes);
            if attempts.len() == 1 {
                return Err(unavailable());
            }
        }
        self.prove(ctx).await
    }

    async fn prove(&self, ctx: ProvingContext) -> Result<Bytes, ProverError> {
        let digest = public_inputs_hashes_with_context(
            &ctx.batch,
            ctx.verification_key
                .unwrap_or_else(|| vkey_of(self.key.address())),
            ctx.l1_context,
        )
        .unwrap()[0];
        *self.seen.lock().unwrap() = Some(ctx);
        tokio::time::sleep(self.delay).await;
        self.finished.store(true, Ordering::SeqCst);
        match self.answer {
            Answer::Sign => Ok(self.sign(digest)),
            Answer::Fail(error) => Err(error()),
            Answer::Panic => panic!("attester crashed"),
            Answer::Pending => panic!("pending prevalidation must not sign"),
        }
    }

    fn vkey(&self) -> B256 {
        B256::ZERO
    }
}

/// The membership-ticket vkey the devnet registers for an ECDSA signer.
fn vkey_of(attester: Address) -> B256 {
    attester.into_word()
}

fn rejected() -> ProverError {
    ProverError::Backend("settlement validation rejected".to_owned())
}

fn unavailable() -> ProverError {
    ProverError::Retryable {
        kind: RetryableProverError::Unavailable,
        message: "connect refused".to_owned(),
    }
}

fn poisoned() -> ProverError {
    ProverError::Actionable {
        failure: ActionableProverFailure::Inbound {
            entry_index: 1,
            entry_hash: B256::repeat_byte(0x11),
        },
        message: "reverted delivery".to_owned(),
    }
}

fn other_poison() -> ProverError {
    ProverError::Actionable {
        failure: ActionableProverFailure::Inbound {
            entry_index: 2,
            entry_hash: B256::repeat_byte(0x22),
        },
        message: "reverted delivery".to_owned(),
    }
}

fn deadline_exceeded() -> ProverError {
    ProverError::Retryable {
        kind: RetryableProverError::DeadlineExceeded,
        message: "the proof ran out of time".to_owned(),
    }
}

const SIGN: Answer = Answer::Sign;
const REJECTED: Answer = Answer::Fail(rejected);
const UNAVAILABLE: Answer = Answer::Fail(unavailable);
const DEADLINE_EXCEEDED: Answer = Answer::Fail(deadline_exceeded);
const POISONED: Answer = Answer::Fail(poisoned);
const OTHER_POISON: Answer = Answer::Fail(other_poison);

fn proof_system(byte: u8) -> Address {
    Address::repeat_byte(byte)
}

/// Attesters with proof systems 0x01, 0x02, ... in the given (delay, answer)
/// order, given to the quorum in reverse.
fn quorum(
    attesters: &[(u64, Answer)],
    grace_ms: u64,
) -> (AttestationQuorum, Vec<Arc<ScriptedAttester>>) {
    let provers: Vec<_> = attesters
        .iter()
        .enumerate()
        .map(|(i, &(delay, answer))| {
            ScriptedAttester::new(u8::try_from(i + 1).unwrap(), delay, answer)
        })
        .collect();
    let members = provers
        .iter()
        .enumerate()
        .rev()
        .map(|(i, prover)| QuorumMember {
            proof_system: proof_system(u8::try_from(i + 1).unwrap()),
            attester: prover.key.address(),
            prover: Arc::clone(prover) as Arc<dyn Prover>,
        })
        .collect();
    (
        AttestationQuorum::new(members, Duration::from_millis(grace_ms)).unwrap(),
        provers,
    )
}

/// Every member registered, with `threshold`.
fn registered(provers: &[Arc<ScriptedAttester>], threshold: usize) -> QuorumRegistration {
    QuorumRegistration::new(
        threshold,
        provers
            .iter()
            .map(|p| Some(vkey_of(p.key.address())))
            .collect(),
    )
    .unwrap()
}

fn context() -> ProvingContext {
    ProvingContext {
        rollup_id: 7,
        ..Default::default()
    }
}

/// A 2 s proof budget, so retryable attesters keep retrying well past every
/// scripted delay.
fn timing() -> RollupTiming {
    RollupTiming::new(12_000, 2_000, 2_000, 100)
}

/// The quorum's proofs, or its prover failure: a window with no proof-start
/// cutoff cannot miss it.
async fn attest_with(
    quorum: &AttestationQuorum,
    registration: QuorumRegistration,
) -> Result<Vec<Attestation>, ProverError> {
    AttestationRound::Quorum {
        quorum,
        registration,
    }
    .attest(
        &context(),
        timing(),
        BundleTarget::NextBlock,
        &TokioClock::new(),
        Default::default(),
    )
    .await
    .map_err(|error| match error {
        ProofError::Prover(error) => error,
        ProofError::CutoffMissed(missed) => panic!("a window with no cutoff: {missed}"),
    })
}

async fn attest(
    quorum: &AttestationQuorum,
    provers: &[Arc<ScriptedAttester>],
    threshold: usize,
) -> Result<Vec<Attestation>, ProverError> {
    attest_with(quorum, registered(provers, threshold)).await
}

fn systems(attestations: &[Attestation]) -> Vec<Address> {
    attestations.iter().map(|a| a.proof_system).collect()
}

/// `batch` as the composer settles it with `attestations`.
fn settled(attestations: Vec<Attestation>) -> EvmBatch {
    let mut batch = context().batch;
    assign_proof_systems(
        &mut batch,
        7,
        attestations.iter().map(|a| a.proof_system).collect(),
    );
    batch.proofs = attestations.into_iter().map(|a| a.proof).collect();
    batch
}

#[test]
fn new_sorts_members_and_rejects_ambiguous_sets() {
    let (quorum, _) = quorum(&[(0, SIGN), (0, SIGN), (0, SIGN)], 0);
    assert_eq!(
        quorum.proof_systems().collect::<Vec<_>>(),
        vec![proof_system(1), proof_system(2), proof_system(3)],
        "members are ordered as the registry requires batch.proofSystems"
    );

    let prover = ScriptedAttester::new(1, 0, SIGN) as Arc<dyn Prover>;
    let member = |ps, attester| QuorumMember {
        proof_system: ps,
        attester,
        prover: Arc::clone(&prover),
    };
    let signer = Address::repeat_byte(0xee);
    assert_eq!(
        AttestationQuorum::new(Vec::new(), Duration::ZERO).unwrap_err(),
        QuorumConfigError::Empty
    );
    assert_eq!(
        AttestationQuorum::new(
            (1..=17).map(|b| member(proof_system(b), signer)).collect(),
            Duration::ZERO
        )
        .unwrap_err(),
        QuorumConfigError::TooMany { count: 17 }
    );
    assert_eq!(
        AttestationQuorum::new(
            vec![
                member(proof_system(1), signer),
                member(Address::ZERO, signer)
            ],
            Duration::ZERO
        )
        .unwrap_err(),
        QuorumConfigError::ZeroProofSystem { index: 1 }
    );
    assert_eq!(
        AttestationQuorum::new(vec![member(proof_system(1), Address::ZERO)], Duration::ZERO)
            .unwrap_err(),
        QuorumConfigError::ZeroAttester { index: 0 }
    );
    assert_eq!(
        AttestationQuorum::new(
            vec![
                member(proof_system(2), signer),
                member(proof_system(2), signer)
            ],
            Duration::ZERO
        )
        .unwrap_err(),
        QuorumConfigError::DuplicateProofSystem {
            proof_system: proof_system(2)
        }
    );
}

#[tokio::test(start_paused = true)]
async fn blob_quorum_members_reuse_the_same_commitments_on_retry() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN), (0, SIGN)], 100);
    let hashes: Arc<[B256]> = vec![B256::repeat_byte(7)].into();
    let (_tx, receiver) = tokio::sync::watch::channel(Some(Arc::clone(&hashes)));
    let proofs = AttestationRound::Quorum {
        quorum: &quorum,
        registration: registered(&provers, 2),
    }
    .attest(
        &context(),
        timing(),
        BundleTarget::NextBlock,
        &TokioClock::new(),
        eez_prover::WindowPreparation {
            blob_hashes: Some(&receiver),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(proofs.len(), 3);
    for prover in provers {
        let attempts = prover.hash_attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts.iter().all(|seen| Arc::ptr_eq(seen, &hashes)));
    }
}

#[tokio::test(start_paused = true)]
async fn each_attester_proves_a_batch_naming_only_its_proof_system() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);

    attest(&quorum, &provers, 2).await.unwrap();

    for (i, prover) in provers.iter().enumerate() {
        let seen = prover.seen.lock().unwrap().clone().unwrap();
        assert_eq!(
            seen.batch.proofSystems,
            vec![proof_system(u8::try_from(i + 1).unwrap())]
        );
        assert_eq!(seen.batch.rollupIdsWithProofSystems.len(), 1);
        assert_eq!(seen.batch.rollupIdsWithProofSystems[0].rollupId, 7);
        assert_eq!(
            seen.batch.rollupIdsWithProofSystems[0].proofSystemIndexes,
            vec![0]
        );
    }
}

/// Each proof, signed over its single-attester batch, is valid in the batch
/// that lists every attester: the contract's per-proof-system digest folds
/// only that proof system's vkey.
#[tokio::test(start_paused = true)]
async fn every_proof_verifies_against_the_settled_batch() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN), (0, SIGN)], 0);

    let batch = settled(attest(&quorum, &provers, 3).await.unwrap());

    assert_eq!(batch.proofSystems.len(), 3);
    for (index, prover) in provers.iter().enumerate() {
        let digests = public_inputs_hashes(&batch, vkey_of(prover.key.address())).unwrap();
        let signature = Signature::try_from(batch.proofs[index].as_ref()).unwrap();
        assert_eq!(
            signature
                .recover_address_from_prehash(&digests[index])
                .unwrap(),
            prover.key.address()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn attesters_answering_within_the_grace_period_are_all_included() {
    let (quorum, provers) = quorum(&[(300, SIGN), (10, SIGN), (50, SIGN), (20, SIGN)], 100);

    let attestations = attest(&quorum, &provers, 2).await.unwrap();

    assert_eq!(
        systems(&attestations),
        vec![proof_system(2), proof_system(3), proof_system(4)],
        "the threshold is met at 20 ms; 0x03 answers within the grace period, 0x01 after it"
    );
}

#[tokio::test(start_paused = true)]
async fn the_grace_period_runs_from_the_threshold_not_from_each_arrival() {
    // Met at 10 ms, so the window closes at 110 ms however many arrive in it.
    let (quorum, provers) = quorum(&[(10, SIGN), (60, SIGN), (105, SIGN), (115, SIGN)], 100);

    let started = Instant::now();
    let attestations = attest(&quorum, &provers, 1).await.unwrap();

    assert_eq!(
        systems(&attestations),
        vec![proof_system(1), proof_system(2), proof_system(3)]
    );
    assert_eq!(started.elapsed(), Duration::from_millis(110));
}

#[tokio::test(start_paused = true)]
async fn attesters_still_running_after_the_grace_period_are_cancelled() {
    // The slow attester answers well within the 2 s proof budget, so only
    // cancellation keeps it from finishing.
    let (quorum, provers) = quorum(&[(10, SIGN), (1_000, SIGN)], 50);

    let attestations = attest(&quorum, &provers, 1).await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;

    assert_eq!(systems(&attestations), vec![proof_system(1)]);
    assert!(
        !provers[1].finished.load(Ordering::SeqCst),
        "the slow attester's call is aborted, not left running"
    );
}

#[tokio::test(start_paused = true)]
async fn a_slow_attester_does_not_delay_a_met_threshold_beyond_the_grace_period() {
    let (quorum, provers) = quorum(&[(10, SIGN), (20, SIGN), (60_000, SIGN)], 100);

    let started = Instant::now();
    let attestations = attest(&quorum, &provers, 2).await.unwrap();

    assert_eq!(
        systems(&attestations),
        vec![proof_system(1), proof_system(2)]
    );
    assert!(started.elapsed() <= Duration::from_millis(120));
}

#[tokio::test(start_paused = true)]
async fn a_lost_quorum_is_reported_without_waiting_for_slow_attesters() {
    // 2 of 3: two refusals lose the quorum, and the slow attester alone can
    // neither meet it nor confirm an eviction.
    let (quorum, provers) = quorum(&[(10, REJECTED), (10, REJECTED), (60_000, SIGN)], 0);

    let started = Instant::now();
    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert!(matches!(error, ProverError::Backend(_)), "{error:?}");
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

#[tokio::test(start_paused = true)]
async fn attesters_sitting_out_are_not_asked_and_do_not_count_towards_blocking() {
    let (quorum, provers) = quorum(&[(0, POISONED), (0, SIGN), (0, SIGN)], 0);
    let mut vkeys = registered(&provers, 2).vkeys;
    vkeys[2] = None;
    let registration = QuorumRegistration::new(2, vkeys).unwrap();

    // Two usable, both needed: one report is enough to block, so it evicts.
    let error = attest_with(&quorum, registration).await.unwrap_err();

    assert!(error.actionable_failure().is_some(), "{error:?}");
    assert!(provers[2].seen.lock().unwrap().is_none());
}

#[test]
fn a_threshold_beyond_the_usable_attesters_is_refused() {
    assert_eq!(
        QuorumRegistration::new(2, vec![None, Some(B256::repeat_byte(1))]).unwrap_err(),
        RegistrationError::Unreachable {
            threshold: 2,
            usable: 1,
            configured: 2,
        }
    );
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_threshold_reports_every_failure() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, REJECTED), (0, REJECTED)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    let ProverError::Backend(message) = error else {
        panic!("expected a backend error, got {error:?}");
    };
    assert!(
        message.contains("1 of 3 attesters proved the window, 2 required"),
        "{message}"
    );
    assert!(
        message.contains(&proof_system(2).to_string())
            && message.contains(&proof_system(3).to_string())
    );
}

/// A prover's own `DEADLINE_EXCEEDED` is its attester's failure: the others
/// still meet the threshold. A slot's proof-start cutoff that has passed is
/// every attester's: the window ends as a cutoff miss, with no proof started.
#[tokio::test(start_paused = true)]
async fn a_passed_cutoff_ends_the_window_but_a_provers_deadline_is_its_own() {
    let (quorum_with_a_slow_prover, provers) =
        quorum(&[(0, DEADLINE_EXCEEDED), (50, SIGN), (50, SIGN)], 0);
    let attestations = attest(&quorum_with_a_slow_prover, &provers, 2)
        .await
        .unwrap();
    assert_eq!(systems(&attestations), [proof_system(2), proof_system(3)]);

    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN), (0, SIGN)], 0);
    let past = BundleTarget::Exact {
        block: 1,
        timestamp: 1,
    };
    let error = AttestationRound::Quorum {
        quorum: &quorum,
        registration: registered(&provers, 2),
    }
    .attest(
        &context(),
        timing(),
        past,
        &TokioClock::new(),
        Default::default(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ProofError::CutoffMissed(_)), "{error:?}");
    assert!(
        provers
            .iter()
            .all(|prover| prover.seen.lock().unwrap().is_none())
    );
}

#[tokio::test(start_paused = true)]
async fn only_retryable_failures_keep_the_window_retryable() {
    let (quorum, provers) = quorum(&[(0, UNAVAILABLE), (0, UNAVAILABLE), (0, SIGN)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert_eq!(
        error.retryable_kind(),
        Some(RetryableProverError::Unavailable),
        "{error:?}"
    );
}

#[test]
fn mixed_retryable_failures_preserve_a_non_outage_kind_in_either_order() {
    for charged_kind in [
        RetryableProverError::DeadlineExceeded,
        RetryableProverError::Aborted,
    ] {
        for kinds in [
            [RetryableProverError::Unavailable, charged_kind],
            [charged_kind, RetryableProverError::Unavailable],
        ] {
            let mut tally = Tally::new(3, 2);
            for (index, kind) in kinds.into_iter().enumerate() {
                tally.record(
                    proof_system(index as u8 + 1),
                    Err(ProverError::Retryable {
                        kind,
                        message: "attempt failed".to_owned(),
                    }),
                );
            }

            let error = tally
                .verdict(1)
                .expect("one pending attester cannot meet quorum");
            assert_eq!(
                error.retryable_kind(),
                Some(charged_kind),
                "a mixed failure must not become an outage because of completion order",
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn one_non_retryable_failure_makes_the_window_a_backend_error() {
    let (quorum, provers) = quorum(&[(0, UNAVAILABLE), (0, REJECTED), (0, SIGN)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert!(matches!(error, ProverError::Backend(_)), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn a_panicking_attester_counts_as_that_attesters_failure() {
    let (quorum, provers) = quorum(&[(0, Answer::Panic), (0, SIGN), (0, SIGN)], 0);

    let attestations = attest(&quorum, &provers, 2).await.unwrap();
    assert_eq!(
        systems(&attestations),
        vec![proof_system(2), proof_system(3)]
    );

    let error = attest(&quorum, &provers, 3).await.unwrap_err();
    let ProverError::Backend(message) = error else {
        panic!("expected a backend error, got {error:?}");
    };
    assert!(
        message.contains(&format!(
            "{}: prover backend: the attester panicked",
            proof_system(1)
        )),
        "{message}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_candidate_reported_by_a_blocking_set_is_evicted() {
    // 2 of 3: two attesters are enough to block the quorum, so two must agree.
    let (quorum, provers) = quorum(&[(0, POISONED), (10, POISONED), (0, SIGN)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert_eq!(
        error.actionable_failure(),
        Some(ActionableProverFailure::Inbound {
            entry_index: 1,
            entry_hash: B256::repeat_byte(0x11),
        })
    );
}

#[tokio::test(start_paused = true)]
async fn one_attester_alone_cannot_evict_a_candidate() {
    let (quorum, provers) = quorum(&[(0, POISONED), (0, REJECTED), (0, SIGN)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert_eq!(error.actionable_failure(), None, "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn disagreeing_attesters_evict_nothing() {
    let (quorum, provers) = quorum(&[(0, POISONED), (0, OTHER_POISON), (0, SIGN)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert_eq!(error.actionable_failure(), None, "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn the_verdict_waits_for_attesters_that_could_still_confirm_an_eviction() {
    // 3 of 4: once 0x01 and 0x02 fail the quorum is lost, but eviction needs
    // two matching reports and 0x03 is still running.
    let (quorum, provers) = quorum(
        &[(0, POISONED), (0, REJECTED), (100, POISONED), (0, SIGN)],
        0,
    );

    let error = attest(&quorum, &provers, 3).await.unwrap_err();

    assert!(error.actionable_failure().is_some(), "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn the_verdict_waits_for_a_first_report_when_the_first_failure_is_not_one() {
    // 2 of 2: one report blocks, so the refusal that loses the quorum must not
    // settle the verdict while 0x02 may still name the candidate.
    let (quorum, provers) = quorum(&[(0, REJECTED), (100, POISONED)], 0);

    let error = attest(&quorum, &provers, 2).await.unwrap_err();

    assert!(error.actionable_failure().is_some(), "{error:?}");
}

fn word(value: u64) -> String {
    format!("{:#066x}", U256::from(value))
}

fn manager() -> Address {
    Address::repeat_byte(0x99)
}

/// Answers the batched reads in their order: `threshold()`, then each member's
/// `verificationKey()` and `signer()`.
fn answering(threshold: u64, members: &[(Answered, Answered)]) -> RootProvider {
    let asserter = Asserter::new();
    push_registration(&asserter, threshold, members);
    ProviderBuilder::default().connect_mocked_client(asserter)
}

fn push_registration(asserter: &Asserter, threshold: u64, members: &[(Answered, Answered)]) {
    asserter.push_success(&word(threshold));
    for (vkey, signer) in members {
        for answer in [vkey, signer] {
            match answer {
                Answered::Word(value) => asserter.push_success(value),
                Answered::Revert => asserter.push_failure_msg("execution reverted"),
            }
        }
    }
}

enum Answered {
    Word(B256),
    Revert,
}

/// `prover`'s registration as the manager and its proof system report it.
fn answers_for(prover: &ScriptedAttester) -> (Answered, Answered) {
    (
        Answered::Word(vkey_of(prover.key.address())),
        Answered::Word(prover.key.address().into_word()),
    )
}

#[tokio::test]
async fn registration_reads_the_threshold_vkeys_and_signers() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
    let provider = answering(2, &[answers_for(&provers[0]), answers_for(&provers[1])]);

    let registration = quorum.registration_at(&provider, manager()).await.unwrap();

    assert_eq!(registration, registered(&provers, 2));
}

/// A shared composer must keep each rollup's manager and live settings separate.
#[tokio::test]
async fn manager_cache_separates_rollups_and_registries_and_survives_cloning() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
    let cloned = quorum.clone();
    let registry_a = Address::repeat_byte(0xa1);
    let registry_b = Address::repeat_byte(0xb1);
    let registrations = [
        (registry_a, 7, Address::repeat_byte(0x91), 1),
        (registry_a, 8, Address::repeat_byte(0x92), 2),
        (registry_b, 7, Address::repeat_byte(0x93), 1),
    ];
    for (registry, rollup_id, manager, threshold) in registrations {
        let asserter = Asserter::new();
        asserter.push_success(&Bytes::from((manager, B256::ZERO, U256::ZERO).abi_encode()));
        push_registration(
            &asserter,
            threshold,
            &[answers_for(&provers[0]), answers_for(&provers[1])],
        );
        let provider = ProviderBuilder::default().connect_mocked_client(asserter);
        let round = quorum.round(&provider, registry, rollup_id).await.unwrap();
        let AttestationRound::Quorum { registration, .. } = round else {
            panic!("two members must use registered quorum settings");
        };
        assert_eq!(registration, registered(&provers, threshold as usize));
    }

    for (registry, rollup_id, manager, old_threshold) in registrations {
        let threshold = 3 - old_threshold;
        let provider = answering(
            threshold,
            &[answers_for(&provers[0]), answers_for(&provers[1])],
        );
        let round = cloned.round(&provider, registry, rollup_id).await.unwrap();
        let AttestationRound::Quorum { registration, .. } = round else {
            panic!("two members must use registered quorum settings");
        };
        assert_eq!(registration, registered(&provers, threshold as usize));

        let asserter = Asserter::new();
        asserter.push_failure_msg("threshold unavailable");
        for prover in &provers {
            asserter.push_success(&vkey_of(prover.key.address()));
            asserter.push_success(&prover.key.address().into_word());
        }
        let provider = ProviderBuilder::default().connect_mocked_client(asserter);
        let error = cloned
            .round(&provider, registry, rollup_id)
            .await
            .unwrap_err();
        let RegistrationError::Read { contract, call, .. } = error else {
            panic!("the current manager's threshold failure must be reported: {error:?}");
        };
        assert_eq!((contract, call.as_str()), (manager, "threshold()"));
    }
}

#[tokio::test]
async fn a_member_whose_proof_system_changed_signer_sits_out() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
    let provider = answering(
        1,
        &[
            (
                Answered::Word(vkey_of(provers[0].key.address())),
                Answered::Word(Address::repeat_byte(0xee).into_word()),
            ),
            answers_for(&provers[1]),
        ],
    );

    let registration = quorum.registration_at(&provider, manager()).await.unwrap();

    let mut expected = registered(&provers, 1).vkeys;
    expected[0] = None;
    assert_eq!(registration, QuorumRegistration::new(1, expected).unwrap());
}

/// A proof system the manager registers but whose `signer()` cannot be read,
/// such as one that is not an `ECDSAProofSystem`, costs the batch only that
/// member.
#[tokio::test]
async fn a_member_whose_registration_cannot_be_read_sits_out() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN), (0, SIGN)], 0);
    let provider = answering(
        2,
        &[
            (
                Answered::Word(vkey_of(provers[0].key.address())),
                Answered::Revert,
            ),
            (Answered::Revert, Answered::Revert),
            answers_for(&provers[2]),
        ],
    );

    let error = quorum
        .registration_at(&provider, manager())
        .await
        .unwrap_err();

    assert_eq!(
        error,
        RegistrationError::Unreachable {
            threshold: 2,
            usable: 1,
            configured: 3,
        }
    );

    let provider = answering(
        1,
        &[
            (
                Answered::Word(vkey_of(provers[0].key.address())),
                Answered::Revert,
            ),
            (Answered::Revert, Answered::Revert),
            answers_for(&provers[2]),
        ],
    );
    let registration = quorum.registration_at(&provider, manager()).await.unwrap();
    let mut expected = registered(&provers, 1).vkeys;
    expected[0] = None;
    expected[1] = None;
    assert_eq!(registration, QuorumRegistration::new(1, expected).unwrap());
}

#[tokio::test]
async fn an_unregistered_member_sits_out() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
    let provider = answering(
        1,
        &[
            answers_for(&provers[0]),
            (Answered::Word(B256::ZERO), Answered::Revert),
        ],
    );

    let registration = quorum.registration_at(&provider, manager()).await.unwrap();

    let mut expected = registered(&provers, 1).vkeys;
    expected[1] = None;
    assert_eq!(registration, QuorumRegistration::new(1, expected).unwrap());
}

#[tokio::test]
async fn a_failed_threshold_read_is_reported() {
    let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
    let asserter = Asserter::new();
    asserter.push_failure_msg("connection reset");
    for prover in &provers {
        asserter.push_success(&vkey_of(prover.key.address()));
        asserter.push_success(&prover.key.address().into_word());
    }
    let provider = ProviderBuilder::default().connect_mocked_client(asserter);

    let error = quorum
        .registration_at(&provider, manager())
        .await
        .unwrap_err();

    let RegistrationError::Read { contract, call, .. } = error else {
        panic!("expected a read error, got {error:?}");
    };
    assert_eq!((contract, call.as_str()), (manager(), "threshold()"));
}

/// One attester reads no registration and is asked under its prover's
/// default verification key.
#[tokio::test(start_paused = true)]
async fn a_lone_attester_reads_no_registration() {
    let (quorum, provers) = quorum(&[(0, SIGN)], 0);
    // Any read would fail on the empty mock.
    let provider = ProviderBuilder::default().connect_mocked_client(Asserter::new());

    let round = quorum
        .round(&provider, Address::repeat_byte(0x98), 7)
        .await
        .unwrap();
    let attestations = round
        .attest(
            &context(),
            timing(),
            BundleTarget::NextBlock,
            &TokioClock::new(),
            Default::default(),
        )
        .await
        .unwrap();

    assert_eq!(systems(&attestations), vec![proof_system(1)]);
    let seen = provers[0].seen.lock().unwrap().clone().unwrap();
    assert_eq!(seen.verification_key, None);
}

/// Lets the spawned prevalidation exchanges run up to their first await.
async fn run_spawned() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

#[tokio::test]
async fn prevalidation_reaches_all_attesters_without_signing_despite_one_failure() {
    for answer in [REJECTED, Answer::Panic] {
        let (quorum, provers) = quorum(&[(0, answer), (0, SIGN)], 0);
        let (anchor, block) = prevalidation_input();

        let mut prevalidation = Prevalidation::new(&quorum);
        prevalidation.offer(7, anchor, &block);
        run_spawned().await;

        for prover in provers {
            assert_eq!(
                *prover.prevalidated.lock().unwrap(),
                Some((7, anchor, block.hash))
            );
            assert!(prover.seen.lock().unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn each_attester_uses_the_registered_opaque_key_for_its_window() {
    for live in [false, true] {
        let (quorum, provers) = quorum(&[(0, SIGN), (0, SIGN)], 0);
        let keys = [B256::repeat_byte(0x44), B256::repeat_byte(0x55)];
        let registration =
            QuorumRegistration::new(2, keys.into_iter().map(Some).collect()).unwrap();
        let mut ctx = context();
        if live {
            ctx.batch.blockNumber = u64::MAX;
            ctx.l1_context = Some(eez_protocol::l1_context::LiveSettlementContext {
                parent_hash: B256::repeat_byte(0x99),
                timestamp: 42,
            });
        }
        let attestations = AttestationRound::Quorum {
            quorum: &quorum,
            registration,
        }
        .attest(
            &ctx,
            timing(),
            BundleTarget::NextBlock,
            &TokioClock::new(),
            Default::default(),
        )
        .await
        .unwrap();

        assert_eq!(attestations.len(), 2);
        for (prover, key) in provers.iter().zip(keys) {
            let seen = prover.seen.lock().unwrap();
            let seen = seen.as_ref().unwrap();
            assert_eq!(seen.verification_key, Some(key));
            assert_eq!(seen.l1_context, ctx.l1_context);
            assert_eq!(seen.batch.blockNumber, ctx.batch.blockNumber);
        }
    }
}

fn prevalidation_input() -> (ProvingAnchor, BlockWitness) {
    let anchor = ProvingAnchor {
        number: 10,
        hash: B256::repeat_byte(0x10),
        state_root: B256::repeat_byte(0x11),
    };
    let block = BlockWitness {
        number: 11,
        hash: B256::repeat_byte(0x12),
        parent_hash: anchor.hash,
        rlp: Bytes::new(),
        witness: Default::default(),
    };
    (anchor, block)
}

struct PrevalidationDrop<'a>(&'a AtomicBool);

impl Drop for PrevalidationDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_busy_attester_skips_blocks_without_holding_up_the_others() {
    let (quorum, provers) = quorum(&[(0, Answer::Pending), (0, SIGN)], 0);
    let (anchor, first) = prevalidation_input();
    let second = BlockWitness {
        number: 12,
        hash: B256::repeat_byte(0x13),
        parent_hash: first.hash,
        ..first.clone()
    };
    let mut prevalidation = Prevalidation::new(&quorum);

    prevalidation.offer(7, anchor, &first);
    run_spawned().await;
    prevalidation.offer(7, anchor, &second);
    run_spawned().await;

    let prevalidated = |i: usize| provers[i].prevalidated.lock().unwrap().map(|(.., h)| h);
    assert_eq!(
        prevalidated(0),
        Some(first.hash),
        "still busy with the first"
    );
    assert_eq!(prevalidated(1), Some(second.hash));
}

#[tokio::test]
async fn dropping_prevalidation_aborts_every_exchange_in_flight() {
    let (quorum, provers) = quorum(&[(0, Answer::Pending), (0, Answer::Pending)], 0);
    let (anchor, block) = prevalidation_input();
    let mut prevalidation = Prevalidation::new(&quorum);
    prevalidation.offer(7, anchor, &block);
    run_spawned().await;
    assert!(
        provers
            .iter()
            .all(|prover| prover.prevalidated.lock().unwrap().is_some())
    );

    drop(prevalidation);
    run_spawned().await;

    assert!(
        provers
            .iter()
            .all(|prover| prover.prevalidation_dropped.load(Ordering::SeqCst))
    );
}
