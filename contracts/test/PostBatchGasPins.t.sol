// SPDX-License-Identifier: MIT
pragma solidity ^0.8.28;

import {Test, console} from "forge-std/Test.sol";

import {EEZ} from "eez-core-protocol/src/EEZ.sol";
import {
    ExecutionEntry,
    ExpectedL1ToL2Call,
    ExpectedRootPerRollup,
    L2ToL1Call,
    ProofSystemBatchPerVerificationEntries,
    RollupIdWithProofSystems,
    RollupUpdate,
    StaticExecutionEntry
} from "eez-core-protocol/src/interfaces/IEEZ.sol";
import {Rollup} from "eez-core-protocol/src/rollupContract/Rollup.sol";
import {deployRollup} from "eez-core-protocol/deployment/RollupDeployment.sol";

import {ECDSAProofSystem} from "../src/ECDSAProofSystem.sol";

/// Empty body, so the per-entry marginal prices EEZ.sol's own bookkeeping
/// instead of the callee's work.
contract EmptyTarget {
    function ping() external {}
}

/// Measures from a caller frame so intrinsic and calldata gas stay out; the
/// Rust side prices those with exact EIP-7623 arithmetic.
///
/// Raw `call`, not a typed one: re-encoding a 51-entry struct would bill the
/// ABI encoder to the per-entry marginal.
contract PostBatchGasProbe {
    function measure(address eez, bytes calldata postCall) external returns (uint256 gasUsed) {
        uint256 start = gasleft();
        (bool ok, bytes memory revertData) = eez.call(postCall);
        gasUsed = start - gasleft();
        if (!ok) {
            assembly {
                revert(add(revertData, 0x20), mload(revertData))
            }
        }
    }
}

/// @notice Pins the two gas constants the composer's drain projects with, so CI
///         fails as soon as EEZ.sol's real cost drifts past a pin.
///
/// @dev Measures `postAndVerifyBatch` on a composer-shaped batch: one leading
///      anchor entry plus N outbound entries, each with a chained state delta.
///
///      Several rung sizes catch nonlinearity from memory growth; the pins must
///      cover the base and the WORST per-entry marginal on the ladder.
contract PostBatchGasPinsTest is Test {
    /// Mirrors `POSTBATCH_BASE_GAS_PIN` in `crates/eez-composer/src/composer.rs`.
    /// Measured 139_129; pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_BASE_GAS_PIN = 160_000;

    /// Mirrors `POSTBATCH_ENTRY_GAS_PIN` in `crates/eez-composer/src/composer.rs`.
    /// Measured 333_730 (worst rung); pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_ENTRY_GAS_PIN = 370_000;

    /// Mirrors `POSTBATCH_CALL_GAS_PIN` in `crates/eez-composer/src/composer.rs`:
    /// what each call past an entry's first adds (its hashing and the inline call
    /// through an established proxy). Measured 15_216 (worst rung); pinned at
    /// measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_CALL_GAS_PIN = 17_000;

    /// Mirrors `POSTBATCH_PROXY_GAS_PIN` in `crates/eez-composer/src/composer.rs`:
    /// the CREATE2 proxy deploy each first-ever source past an entry's first adds.
    /// Measured 287_290 (worst rung); pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_PROXY_GAS_PIN = 317_000;

    /// Mirrors `POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN` in `crates/eez-composer/src/composer.rs`:
    /// what each `ECDSAProofSystem` beyond the first adds. Measured 12_264 (sixteen
    /// proof systems, four entries); pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN = 14_000;

    /// Mirrors `POSTBATCH_READ_WORD_GAS_PIN` in `crates/eez-composer/src/composer/budget.rs`:
    /// what each stored return-data word of an L1-to-L2 read or call adds. Measured
    /// 22_207 (worst rung); pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_READ_WORD_GAS_PIN = 25_000;

    /// Mirrors `POSTBATCH_STALE_WORD_GAS_PIN` in `crates/eez-composer/src/composer/budget.rs`:
    /// what each word of longer return data left in a reused queue slot adds.
    /// Measured 5_075; pinned at measured x 1.10 rounded up.
    uint256 private constant POSTBATCH_STALE_WORD_GAS_PIN = 5_600;

    /// Storage slots of the `returnData` queued at index 1 for `ROLLUP_ID`, as
    /// `queued_return_data_slot` in `crates/eez-composer/src/composer/budget.rs`
    /// computes them.
    bytes32 private constant ENTRY_RETURN_DATA_SLOT =
        0xe892ac04930c61e7e70906a735351f5cb61416eefa4c23e40f14a05e7e1c7a27;
    bytes32 private constant STATIC_ENTRY_RETURN_DATA_SLOT =
        0xfb5607fdc666111a5d908842880238ab1a0c05dc0ec7579567d105da574e741a;

    /// Mirrors `READ_SCAN_GAS_PIN` in `crates/eez-composer/src/composer/budget.rs`:
    /// what each static entry ahead of a read's own adds to the L1 tx making it.
    /// Measured 13_540 (worst rung); pinned at measured x 1.10 rounded up.
    uint256 private constant READ_SCAN_GAS_PIN = 15_000;

    /// Mirrors `READ_LOOKUP_GAS_PIN` in `crates/eez-composer/src/composer/budget.rs`:
    /// what a read costs the L1 tx making it when its static entry is the first.
    /// Measured 39_745 (`--isolate`; 32_245 without); pinned at measured x 1.10
    /// rounded up.
    uint256 private constant READ_LOOKUP_GAS_PIN = 44_000;

    /// Mirrors `READ_LOOKUP_WORD_GAS_PIN` in `crates/eez-composer/src/composer/budget.rs`:
    /// what each return-data word adds to that. Measured 2_705 (worst rung);
    /// pinned at measured x 1.10 rounded up.
    uint256 private constant READ_LOOKUP_WORD_GAS_PIN = 3_000;

    uint64 private constant ROLLUP_ID = 1;
    uint256 private constant PROVER_KEY = 0xA11CE;
    bytes32 private constant GENESIS_ROOT = keccak256("postbatch gas pin genesis");

    PostBatchGasProbe private probe;

    /// Accounts touched while building a rung; all cooled before the measured
    /// call, because EIP-2929 warm access is far cheaper and a real batch is cold.
    address[] private touched;

    /// L1-to-L2 reads and calls every built batch carries, and each one's
    /// return-data words.
    uint256 private reads;
    uint256 private deferredCalls;
    uint256 private readWords;
    /// When set, every read is this call, pinned to a root that is not live
    /// unless `readsLive`.
    bytes32 private readHash;
    bool private readsLive;

    function setUp() external {
        vm.roll(100);
        vm.warp(1_700_000_000);
        vm.setBlockhash(99, keccak256("gas pin L1 parent"));
        probe = new PostBatchGasProbe();
    }

    function testPostBatchGasPinsCoverTheLadder() external {
        _checkGasPins(0);
    }

    function testLivePostBatchGasPinsCoverTheLadder() external {
        _checkGasPins(type(uint64).max);
    }

    function _checkGasPins(uint64 blockNumber) private {
        uint256[4] memory ladder = [uint256(1), 2, 10, 50];
        uint256 base = _rung(0, 1, true, 1, blockNumber);
        console.log("base (leading immediate only):", base);

        uint256 worstMarginal;
        // A sender's first outbound settlement also CREATE2-deploys its source
        // proxy in the batch, which costs more than the entry's own bookkeeping.
        //
        // The compose-time probe deploys that proxy in a separate frame, so its
        // gas never reaches `target_gas` and the entry pin must absorb it.
        //
        // Both ladders run, so the pin has to hold for the cheap established
        // sender and for the costly first-ever one.
        for (uint256 proxies = 0; proxies < 2; proxies++) {
            bool preCreated = proxies == 0;
            console.log(preCreated ? "-- established source proxies" : "-- first-ever source proxies");
            for (uint256 i = 0; i < ladder.length; i++) {
                uint256 gasUsed = _rung(ladder[i], 1, preCreated, 1, blockNumber);
                uint256 marginal = (gasUsed - base) / ladder[i];
                console.log("outbound entries:", ladder[i]);
                console.log("  gas:", gasUsed);
                console.log("  marginal per entry:", marginal);
                if (marginal > worstMarginal) worstMarginal = marginal;
            }
        }

        console.log("worst marginal:", worstMarginal);
        // The 10% slack covers what this ladder cannot show: the DA payload's
        // `keccak256` and memory growth (no `callData` here), plus solc drift.
        //
        // The inner target call sits inside the marginal, and at runtime the
        // composer also charges its probed `target_gas`, so it is paid twice.
        assertLe(base, POSTBATCH_BASE_GAS_PIN, "observed base exceeds POSTBATCH_BASE_GAS_PIN");
        assertLe(worstMarginal, POSTBATCH_ENTRY_GAS_PIN, "observed marginal exceeds POSTBATCH_ENTRY_GAS_PIN");
    }

    /// An outbound group settles as one entry carrying all its calls. Each call
    /// past the first adds its hashing and inline call, and one from a
    /// first-ever source also deploys that source's proxy.
    function testPostBatchGasPinsCoverGroupCalls() external {
        _checkGroupCallGasPins(0);
    }

    function testLivePostBatchGasPinsCoverGroupCalls() external {
        _checkGroupCallGasPins(type(uint64).max);
    }

    function _checkGroupCallGasPins(uint64 blockNumber) private {
        uint256[3] memory entryRungs = [uint256(1), 4, 10];
        uint256[2] memory callRungs = [uint256(2), 8];
        uint256 worstCall;
        uint256 worstProxy;
        for (uint256 e = 0; e < entryRungs.length; e++) {
            uint256 oneEstablished = _rung(entryRungs[e], 1, true, 1, blockNumber);
            uint256 oneFirstEver = _rung(entryRungs[e], 1, false, 1, blockNumber);
            for (uint256 c = 0; c < callRungs.length; c++) {
                uint256 extraCalls = entryRungs[e] * (callRungs[c] - 1);
                uint256 established = _rung(entryRungs[e], callRungs[c], true, 1, blockNumber);
                uint256 firstEver = _rung(entryRungs[e], callRungs[c], false, 1, blockNumber);
                uint256 callMarginal = (established - oneEstablished) / extraCalls;
                uint256 proxyMarginal = ((firstEver - established) - (oneFirstEver - oneEstablished)) / extraCalls;
                console.log("entries:", entryRungs[e]);
                console.log("  calls per entry:", callRungs[c]);
                console.log("  marginal per extra call:", callMarginal);
                console.log("  marginal per extra proxy deploy:", proxyMarginal);
                if (callMarginal > worstCall) worstCall = callMarginal;
                if (proxyMarginal > worstProxy) worstProxy = proxyMarginal;
            }
        }
        console.log("worst marginal per extra call:", worstCall);
        console.log("worst marginal per extra proxy deploy:", worstProxy);
        assertLe(worstCall, POSTBATCH_CALL_GAS_PIN, "observed marginal exceeds POSTBATCH_CALL_GAS_PIN");
        assertLe(worstProxy, POSTBATCH_PROXY_GAS_PIN, "observed marginal exceeds POSTBATCH_PROXY_GAS_PIN");
    }

    /// An L1-to-L2 read is stored as a static entry, return data included. Its
    /// fixed part fits the entry pin and its return data the word pin.
    function testPostBatchGasPinsCoverReads() external {
        _checkQueuedGasPins(0, false);
    }

    function testLivePostBatchGasPinsCoverReads() external {
        _checkQueuedGasPins(type(uint64).max, false);
    }

    /// An L1-to-L2 call is stored as a deferred entry, under the same pins.
    function testPostBatchGasPinsCoverDeferredCalls() external {
        _checkQueuedGasPins(0, true);
    }

    function testLivePostBatchGasPinsCoverDeferredCalls() external {
        _checkQueuedGasPins(type(uint64).max, true);
    }

    function _checkQueuedGasPins(uint64 blockNumber, bool calls) private {
        uint256[2] memory readRungs = [uint256(1), 10];
        uint256[4] memory wordRungs = [uint256(0), 1, 32, 128];
        uint256 base = _rung(0, 1, true, 1, blockNumber);
        uint256 worstWord;
        for (uint256 r = 0; r < readRungs.length; r++) {
            if (calls) deferredCalls = readRungs[r];
            else reads = readRungs[r];
            uint256 oneWord;
            for (uint256 w = 0; w < wordRungs.length; w++) {
                readWords = wordRungs[w];
                uint256 marginal = (_rung(0, 1, true, 1, blockNumber) - base) / readRungs[r];
                console.log(calls ? "calls:" : "reads:", readRungs[r]);
                console.log("  return-data words:", readWords);
                console.log("  marginal per read:", marginal);
                assertLe(
                    marginal,
                    POSTBATCH_ENTRY_GAS_PIN + POSTBATCH_READ_WORD_GAS_PIN * readWords,
                    "observed read exceeds its entry and word pins"
                );
                if (readWords == 1) oneWord = marginal;
                if (readWords > 1) {
                    uint256 word = (marginal - oneWord) / (readWords - 1);
                    if (word > worstWord) worstWord = word;
                }
            }
        }
        console.log("worst marginal per return-data word:", worstWord);
        assertLe(worstWord, POSTBATCH_READ_WORD_GAS_PIN, "observed marginal exceeds POSTBATCH_READ_WORD_GAS_PIN");
    }

    /// EEZ.sol reuses queue slots, so an entry clears what longer return data the
    /// slot holds. The composer reads that length from the slots pinned here.
    function testStaleWordGasPinCoversReusedQueueSlots() external {
        _checkStaleWordGasPin(true, ENTRY_RETURN_DATA_SLOT);
        _checkStaleWordGasPin(false, STATIC_ENTRY_RETURN_DATA_SLOT);
    }

    function _checkStaleWordGasPin(bool calls, bytes32 returnDataSlot) private {
        delete touched;
        (EEZ eez, ECDSAProofSystem[] memory proofSystems) = _deployProtocol(1);
        (deferredCalls, reads) = calls ? (uint256(2), uint256(0)) : (uint256(0), uint256(2));
        uint256 words = 128;
        readWords = words;
        _measurePost(eez, proofSystems);
        assertEq(uint256(vm.load(address(eez), returnDataSlot)), 2 * 32 * words + 1, "return data slot moved");
        readWords = 0;
        uint256 stale = _measurePost(eez, proofSystems);
        uint256 marginal = (stale - _measurePost(eez, proofSystems)) / (2 * words);
        console.log(calls ? "calls: marginal per stale word:" : "reads: marginal per stale word:", marginal);
        assertLe(marginal, POSTBATCH_STALE_WORD_GAS_PIN, "observed marginal exceeds POSTBATCH_STALE_WORD_GAS_PIN");
    }

    function _measurePost(EEZ eez, ECDSAProofSystem[] memory proofSystems) private returns (uint256) {
        bytes memory postCall = _postCall(eez, proofSystems, address(0), 0, 1, true, 0);
        for (uint256 i = 0; i < touched.length; i++) {
            vm.cool(touched[i]);
        }
        return probe.measure(address(eez), postCall);
    }

    /// A read scans the static entries ahead of its own. One for the same call
    /// at another root costs most: its root pin is read too.
    function testReadScanGasPinCoversEntriesAhead() external {
        uint256[3] memory rungs = [uint256(1), 10, 50];
        uint256 none = _lookupGas(0, false);
        for (uint256 i = 0; i < rungs.length; i++) {
            uint256 marginal = (_lookupGas(rungs[i], false) - none) / rungs[i];
            console.log("static entries ahead:", rungs[i]);
            console.log("  marginal per entry:", marginal);
            assertLe(marginal, READ_SCAN_GAS_PIN, "observed marginal exceeds READ_SCAN_GAS_PIN");
        }
    }

    /// A read also loads its own static entry, return data included.
    function testReadLookupGasPinsCoverReturnData() external {
        uint256[4] memory wordRungs = [uint256(1), 32, 128, 600];
        readWords = 0;
        uint256 empty = _lookupGas(1, true);
        console.log("lookup without return data:", empty);
        assertLe(empty, READ_LOOKUP_GAS_PIN, "observed lookup exceeds READ_LOOKUP_GAS_PIN");
        for (uint256 i = 0; i < wordRungs.length; i++) {
            readWords = wordRungs[i];
            uint256 marginal = (_lookupGas(1, true) - empty) / readWords;
            console.log("return-data words:", readWords);
            console.log("  marginal per word:", marginal);
            assertLe(marginal, READ_LOOKUP_WORD_GAS_PIN, "observed marginal exceeds READ_LOOKUP_WORD_GAS_PIN");
        }
    }

    /// Gas of a read through its proxy that finds the first of `entries` if they
    /// are `live`, and scans them all otherwise.
    function _lookupGas(uint256 entries, bool live) private returns (uint256 gasUsed) {
        delete touched;
        (EEZ eez, ECDSAProofSystem[] memory proofSystems) = _deployProtocol(1);
        address proxy = eez.createCrossChainProxy(address(0xBEEF), ROLLUP_ID);
        touched.push(proxy);
        reads = entries;
        readsLive = live;
        readHash = eez.computeCrossChainCallHash(
            true, address(this), eez.MAINNET_ROLLUP_ID(), address(0xBEEF), ROLLUP_ID, 0, 0, ""
        );
        (bool posted,) = address(eez).call(_postCall(eez, proofSystems, address(0), 0, 1, true, 0));
        assertTrue(posted, "post");
        for (uint256 i = 0; i < touched.length; i++) {
            vm.cool(touched[i]);
        }
        uint256 before = gasleft();
        (bool found, bytes memory reason) = proxy.staticcall("");
        gasUsed = before - gasleft();
        assertEq(found, live, "an entry matches when live");
        if (!live) assertEq(bytes4(reason), bytes4(keccak256("ExecutionNotFound()")), "lookup failure");
    }

    /// A batch attested by M of N attesters carries one proof per proof system,
    /// and each adds a manager vkey read, a verify call and its calldata. Swept
    /// up to `MAX_ATTESTERS` (16), on an empty batch and on one carrying entries.
    function testPostBatchGasPinCoversEveryProofSystem() external {
        _checkProofSystemGasPin(0);
    }

    function testLivePostBatchGasPinCoversEveryProofSystem() external {
        _checkProofSystemGasPin(type(uint64).max);
    }

    function _checkProofSystemGasPin(uint64 blockNumber) private {
        uint256[5] memory counts = [uint256(1), 2, 4, 8, 16];
        uint256[2] memory entries = [uint256(0), 4];
        uint256 worstMarginal;
        for (uint256 e = 0; e < entries.length; e++) {
            uint256 single = _rung(entries[e], 1, true, 1, blockNumber);
            for (uint256 i = 1; i < counts.length; i++) {
                uint256 gasUsed = _rung(entries[e], 1, true, counts[i], blockNumber);
                uint256 marginal = (gasUsed - single) / (counts[i] - 1);
                console.log("outbound entries:", entries[e]);
                console.log("  proof systems:", counts[i]);
                console.log("  gas:", gasUsed);
                console.log("  marginal per proof system:", marginal);
                if (marginal > worstMarginal) worstMarginal = marginal;
            }
        }

        console.log("worst marginal per proof system:", worstMarginal);
        assertLe(
            worstMarginal,
            POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN,
            "observed marginal exceeds POSTBATCH_ECDSA_PROOF_SYSTEM_GAS_PIN"
        );
    }

    /// A fresh deployment per rung, so every rung pays the same cold start and
    /// the marginal is a clean difference.
    ///
    /// `preCreateProxies` off measures a sender's first settlement, with the
    /// proxy deployed inside the batch.
    function _rung(
        uint256 outboundEntries,
        uint256 callsPerEntry,
        bool preCreateProxies,
        uint256 attesters,
        uint64 blockNumber
    )
        private
        returns (uint256 gasUsed)
    {
        delete touched;
        (EEZ eez, ECDSAProofSystem[] memory proofSystems) = _deployProtocol(attesters);
        EmptyTarget target = new EmptyTarget();
        touched.push(address(target));

        bytes memory postCall = _postCall(
            eez, proofSystems, address(target), outboundEntries, callsPerEntry, preCreateProxies, blockNumber
        );
        for (uint256 i = 0; i < touched.length; i++) {
            vm.cool(touched[i]);
        }
        gasUsed = probe.measure(address(eez), postCall);
    }

    /// Mirrors `scripts/deploy.sh`: registry, one proof system per attester and a
    /// manager requiring all of them, each vkey the signer-address membership
    /// ticket, then `registerRollup`. Proof systems are sorted by address, as the
    /// registry requires.
    function _deployProtocol(uint256 attesters) private returns (EEZ eez, ECDSAProofSystem[] memory proofSystems) {
        eez = new EEZ(address(0xDEAD));
        proofSystems = new ECDSAProofSystem[](attesters);
        for (uint256 i = 0; i < attesters; i++) {
            proofSystems[i] = new ECDSAProofSystem(vm.addr(PROVER_KEY + i));
        }
        for (uint256 i = 1; i < attesters; i++) {
            for (uint256 j = i; j > 0 && address(proofSystems[j]) < address(proofSystems[j - 1]); j--) {
                (proofSystems[j], proofSystems[j - 1]) = (proofSystems[j - 1], proofSystems[j]);
            }
        }

        address[] memory addresses = new address[](attesters);
        bytes32[] memory vkeys = new bytes32[](attesters);
        for (uint256 i = 0; i < attesters; i++) {
            addresses[i] = address(proofSystems[i]);
            vkeys[i] = bytes32(uint256(uint160(proofSystems[i].signer())));
            touched.push(address(proofSystems[i]));
        }
        Rollup manager = deployRollup(address(eez), address(this), attesters, addresses, vkeys);

        assertEq(eez.registerRollup(address(manager), GENESIS_ROOT), ROLLUP_ID, "unexpected rollup id");
        touched.push(address(eez));
        touched.push(address(manager));
    }

    /// A composer-shaped call: the leading anchor plus `outboundEntries` entries,
    /// all immediate, then the configured calls, with state deltas chained from
    /// the live root.
    function _postCall(
        EEZ eez,
        ECDSAProofSystem[] memory attesters,
        address target,
        uint256 outboundEntries,
        uint256 callsPerEntry,
        bool preCreateProxies,
        uint64 blockNumber
    ) private returns (bytes memory) {
        (, bytes32 root,) = eez.rollups(ROLLUP_ID);
        ExecutionEntry[] memory entries = new ExecutionEntry[](1 + outboundEntries + deferredCalls);

        bytes32 next = keccak256(abi.encodePacked(root));
        entries[0] = _entry(eez, root, next, new L2ToL1Call[](0));
        root = next;

        for (uint256 i = 0; i < outboundEntries; i++) {
            L2ToL1Call[] memory calls = new L2ToL1Call[](callsPerEntry);
            for (uint256 j = 0; j < callsPerEntry; j++) {
                // A distinct sender per call: shared senders would warm the
                // proxy account and understate the marginal.
                address source = address(uint160(0x5000 + i * callsPerEntry + j));
                calls[j] = L2ToL1Call({
                    revertNextNCalls: 0,
                    isStatic: false,
                    gas: 0,
                    sourceAddress: source,
                    sourceRollupId: ROLLUP_ID,
                    targetAddress: target,
                    value: 0,
                    data: abi.encodeCall(EmptyTarget.ping, ())
                });
                if (preCreateProxies) {
                    touched.push(eez.createCrossChainProxy(source, ROLLUP_ID));
                }
            }
            next = keccak256(abi.encodePacked(root));
            entries[1 + i] = _entry(eez, root, next, calls);
            root = next;
        }
        for (uint256 i = 0; i < deferredCalls; i++) {
            next = keccak256(abi.encodePacked(root));
            ExecutionEntry memory entry = _entry(eez, root, next, new L2ToL1Call[](0));
            entry.proxyEntryHash = keccak256(abi.encode("call", i));
            entry.returnData = _returnData(i);
            entries[1 + outboundEntries + i] = entry;
            root = next;
        }

        address[] memory proofSystems = new address[](attesters.length);
        uint64[] memory indexes = new uint64[](attesters.length);
        for (uint256 i = 0; i < attesters.length; i++) {
            proofSystems[i] = address(attesters[i]);
            indexes[i] = uint64(i);
        }
        RollupIdWithProofSystems[] memory rollupIds = new RollupIdWithProofSystems[](1);
        rollupIds[0] = RollupIdWithProofSystems({rollupId: ROLLUP_ID, proofSystemIndexes: indexes});
        bytes[] memory proofs = new bytes[](attesters.length);

        ProofSystemBatchPerVerificationEntries memory batch = ProofSystemBatchPerVerificationEntries({
            expectedRootPerRollup: new ExpectedRootPerRollup[](0),
            entries: entries,
            staticEntries: _readEntries(root),
            immediateEntryCount: 1 + outboundEntries,
            immediateStaticEntryCount: 0,
            proofSystems: proofSystems,
            rollupIdsWithProofSystems: rollupIds,
            blobIndices: new uint256[](0),
            callData: "",
            proofs: proofs,
            blockNumber: blockNumber,
            bindMsgSenderInPublicInput: false
        });
        for (uint256 i = 0; i < attesters.length; i++) {
            batch.proofs[i] = _proof(attesters[i], _publicInputsHash(batch, attesters[i].signer()));
        }
        return abi.encodeCall(EEZ.postAndVerifyBatch, (batch));
    }

    /// The configured reads, each pinned to `root` with nonzero return data.
    function _readEntries(bytes32 root) private view returns (StaticExecutionEntry[] memory entries) {
        entries = new StaticExecutionEntry[](reads);
        for (uint256 i = 0; i < reads; i++) {
            ExpectedRootPerRollup[] memory roots = new ExpectedRootPerRollup[](1);
            roots[0] = ExpectedRootPerRollup({
                rollupId: ROLLUP_ID, root: readHash == 0 || readsLive ? root : keccak256(abi.encode("stale", i))
            });
            entries[i] = StaticExecutionEntry({
                expectedRoots: roots,
                proxyEntryHash: readHash == 0 ? keccak256(abi.encode("read", i)) : readHash,
                l2ToL1Calls: new L2ToL1Call[](0),
                rollingHash: bytes32(0),
                destinationRollupId: ROLLUP_ID,
                success: true,
                returnData: _returnData(i)
            });
        }
    }

    /// `readWords` nonzero words, distinct per queued entry `i`.
    function _returnData(uint256 i) private view returns (bytes memory) {
        bytes32[] memory words = new bytes32[](readWords);
        for (uint256 w = 0; w < readWords; w++) {
            words[w] = keccak256(abi.encode(i, w));
        }
        return abi.encodePacked(words);
    }

    /// An outbound settlement entry: `proxyEntryHash == 0` so EEZ.sol drains it
    /// inline, one state delta chaining `currentRoot` to the prior `newRoot`.
    function _entry(EEZ eez, bytes32 currentRoot, bytes32 newRoot, L2ToL1Call[] memory calls)
        private
        view
        returns (ExecutionEntry memory)
    {
        RollupUpdate[] memory updates = new RollupUpdate[](1);
        updates[0] = RollupUpdate({rollupId: ROLLUP_ID, currentRoot: currentRoot, newRoot: newRoot, etherDelta: 0});
        return ExecutionEntry({
            rollupUpdates: updates,
            proxyEntryHash: bytes32(0),
            l2ToL1Calls: calls,
            expectedL1ToL2Calls: new ExpectedL1ToL2Call[](0),
            rollingHash: _rollingHash(eez, updates, calls),
            destinationRollupId: ROLLUP_ID,
            success: true,
            returnData: ""
        });
    }

    /// EEZBase's tagged fold for this shape: the entry seed, then CALL_BEGIN and
    /// CALL_END per call. Every call succeeds with empty return data.
    function _rollingHash(EEZ eez, RollupUpdate[] memory updates, L2ToL1Call[] memory calls)
        private
        view
        returns (bytes32 hash)
    {
        for (uint256 i = 0; i < updates.length; i++) {
            hash = keccak256(abi.encodePacked(hash, updates[i].rollupId, updates[i].currentRoot));
        }
        hash = keccak256(abi.encodePacked(hash, bytes32(0))); // proxyEntryHash
        for (uint256 i = 0; i < calls.length; i++) {
            bytes32 callHash = eez.computeCrossChainCallHash(
                false,
                calls[i].sourceAddress,
                calls[i].sourceRollupId,
                calls[i].targetAddress,
                eez.MAINNET_ROLLUP_ID(),
                calls[i].value,
                0,
                calls[i].data
            );
            hash = keccak256(abi.encodePacked(hash, uint8(1), callHash)); // CALL_BEGIN
            hash = keccak256(abi.encodePacked(hash, uint8(2), true)); // CALL_END(true, "")
        }
    }

    /// Mirrors `EEZ._verifyProofSystemBatch` for one rollup and one attester,
    /// including the reference manager's parent/time profile for live batches.
    function _publicInputsHash(ProofSystemBatchPerVerificationEntries memory batch, address signer)
        private
        view
        returns (bytes32)
    {
        bytes32[] memory entryHashes = new bytes32[](batch.entries.length);
        for (uint256 i = 0; i < batch.entries.length; i++) {
            entryHashes[i] = keccak256(abi.encode(batch.entries[i]));
        }

        bytes32[] memory staticEntryHashes = new bytes32[](batch.staticEntries.length);
        for (uint256 i = 0; i < batch.staticEntries.length; i++) {
            staticEntryHashes[i] = keccak256(abi.encode(batch.staticEntries[i]));
        }

        bytes32[] memory customDataHashes = new bytes32[](1);
        bytes memory customData =
            batch.blockNumber == 0 ? bytes("") : abi.encode(block.timestamp, blockhash(block.number - 1));
        customDataHashes[0] = keccak256(abi.encode(ROLLUP_ID, customData));
        bytes32 sharedPublicInput = keccak256(
            abi.encodePacked(
                abi.encode(entryHashes),
                abi.encode(staticEntryHashes),
                abi.encode(new bytes32[](0)),
                keccak256(batch.callData),
                abi.encode(customDataHashes),
                address(0)
            )
        );
        bytes32 vkey = bytes32(uint256(uint160(signer)));
        bytes32 accumulator = keccak256(abi.encode(bytes32(0), ROLLUP_ID, vkey));
        return keccak256(abi.encodePacked(sharedPublicInput, accumulator));
    }

    function _proof(ECDSAProofSystem proofSystem, bytes32 publicInputsHash) private view returns (bytes memory) {
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(_keyOf(proofSystem.signer()), publicInputsHash);
        return abi.encodePacked(r, s, v);
    }

    function _keyOf(address signer) private pure returns (uint256 key) {
        for (key = PROVER_KEY; vm.addr(key) != signer; key++) {}
    }
}
