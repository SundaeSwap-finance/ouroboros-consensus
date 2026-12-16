{-# LANGUAGE TypeApplications #-}

-- | Checks the Leios functions of a Shelley-based block.
module Test.Consensus.Shelley.Leios (tests) where

import Cardano.Ledger.BaseTypes (StrictMaybe (..))
import qualified Cardano.Ledger.Block as SL
import Cardano.Ledger.Core (Tx, TxLevel (TopTx))
import qualified Cardano.Ledger.Core as Core
import Cardano.Ledger.Dijkstra (DijkstraEra)
import Cardano.Ledger.Hashes (originalBytes)
import qualified Cardano.Ledger.TxIn as SL (TxId)
import Cardano.Protocol.Leios.BlockHeader
  ( HeaderBody (..)
  , HeaderBodyRaw (..)
  , headerBody
  , headerSig
  , mkHeaderBody
  )
import qualified Cardano.Protocol.Leios.BlockHeader as Leios (Header (..))
import qualified Data.ByteString.Char8 as BS8
import Data.Foldable (toList)
import Lens.Micro ((^.))
import Ouroboros.Consensus.Block
import Ouroboros.Consensus.Leios.Types (LeiosTx (..), SerialisedEndorserBlock (..))
import Ouroboros.Consensus.Shelley.HFEras (StandardDijkstraBlock)
import Ouroboros.Consensus.Shelley.Ledger
import Ouroboros.Consensus.Shelley.Leios ()
import Ouroboros.Network.Block (Serialised (..))
import Test.Cardano.Ledger.Dijkstra.Arbitrary
  ( genSmallDijkstraCertBlockBody
  , genSmallDijkstraTxsBlockBody
  )
import qualified Test.Consensus.Shelley.Examples as Shelley
import Test.QuickCheck.Gen (unGen)
import Test.QuickCheck.Random (mkQCGen)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertFailure, testCase)
import Test.Tasty.QuickCheck
import Test.Util.Serialisation.Examples (Examples (..))

tests :: TestTree
tests =
  testGroup
    "Leios"
    [ testProperty
        "inlineEndorserBlockTxs keeps a CertRB's hash and certificate, and adds the transactions in order"
        prop_inlineEndorserBlockTxs
    , testCase "inlineEndorserBlockTxs fails on transactions that do not decode" $
        case inlineEndorserBlockTxs undecodableEb (fixed genCertRb) of
          Left UndecodableEndorserBlockTxs{} -> pure ()
          Left err -> assertFailure $ "unexpected error: " <> show err
          Right _ -> assertFailure "expected UndecodableEndorserBlockTxs"
    ]
 where
  undecodableEb = (serialisedEb []){serialisedTransactions = [MkLeiosTx (BS8.pack "not a tx")]}

-- | The CertRB with the endorser block's transactions keeps the stored CertRB's
-- hash and certificate, and holds the transactions, in order. Its header keeps
-- the stored body hash, so it no longer matches the body.
--
-- It runs 20 cases, because Dijkstra transactions are slow to generate.
prop_inlineEndorserBlockTxs :: Property
prop_inlineEndorserBlockTxs =
  withNumTests 20 . forAllShow genCertRb (show . blockPoint) $ \certRb ->
    forAllShow genEbTxs (show . map Core.txIdTx) $ \ebTxs ->
      case inlineEndorserBlockTxs (serialisedEb ebTxs) certRb of
        Left err -> counterexample (show err) False
        Right got ->
          conjoin
            [ counterexample "hash" $ blockHash got === blockHash certRb
            , counterexample "certificate" $ blockLeiosCert got === blockLeiosCert certRb
            , counterexample "transactions" $ txIdsOf got === map Core.txIdTx ebTxs
            , counterexample "body hash of the stored CertRB" $ bodyHashMatches certRb
            , counterexample "body hash of the CertRB with the transactions" $
                not (bodyHashMatches got)
            ]

-- | A CertRB in the form the node stores it, built on the example block's
-- header: a certificate in its body and no transactions.
genCertRb :: Gen StandardDijkstraBlock
genCertRb = do
  body <- genSmallDijkstraCertBlockBody @DijkstraEra
  pure . mkShelleyBlock $ SL.Block (Leios.Header (hb' body) (headerSig hdr)) body
 where
  SL.Block hdr _ = shelleyBlockRaw (firstExample Shelley.examplesDijkstra)
  hb = headerBody hdr
  hb' body =
    mkHeaderBody (Proxy @DijkstraEra) $
      HeaderBodyRaw
        { hbrBlockNo = hbBlockNo hb
        , hbrSlotNo = hbSlotNo hb
        , hbrPrev = hbPrev hb
        , hbrVk = hbVk hb
        , hbrVrfVk = hbVrfVk hb
        , hbrVrfRes = hbVrfRes hb
        , hbrBodySize = hbBodySize hb
        , hbrBodyHash = Core.hashBlockBody body
        , hbrOCert = hbOCert hb
        , hbrVersionInfo = hbVersionInfo hb
        , hbrBlockBodyContainsLeiosCert = True
        , hbrEbReferencesAnnouncement = SNothing
        }

-- | 1 to 5 small transactions, in order.
genEbTxs :: Gen [Tx TopTx DijkstraEra]
genEbTxs = do
  n <- choose (1, 5)
  (concat <$> vectorOf n (resize 5 genTxs)) `suchThat` (not . null)
 where
  genTxs = toList . (^. Core.txSeqBlockBodyL) <$> genSmallDijkstraTxsBlockBody @DijkstraEra

-- | An endorser block with these transactions, as the LeiosDB stores it.
-- 'inlineEndorserBlockTxs' reads only the transactions, so the endorsement is
-- left empty.
serialisedEb :: [Tx TopTx DijkstraEra] -> SerialisedEndorserBlock
serialisedEb txs =
  MkSerialisedEndorserBlock
    { serialisedEndorsement = Serialised mempty
    , serialisedTransactions = map (MkLeiosTx . originalBytes) txs
    }

-- | The transaction IDs in the block's body, in order.
txIdsOf :: StandardDijkstraBlock -> [SL.TxId]
txIdsOf blk =
  let SL.Block _ body = shelleyBlockRaw blk
   in map Core.txIdTx (toList (body ^. Core.txSeqBlockBodyL))

-- | Whether the body hash in the header matches the body.
bodyHashMatches :: StandardDijkstraBlock -> Bool
bodyHashMatches blk =
  let SL.Block hdr body = shelleyBlockRaw blk
   in Core.hashBlockBody body == hbBodyHash (headerBody hdr)

-- | A value from the generator, the same on every run, so a failure can be
-- reproduced.
fixed :: Gen a -> a
fixed gen = unGen gen (mkQCGen 0) 30

firstExample :: Examples blk -> blk
firstExample examples = case exampleBlock examples of
  (_, blk) : _ -> blk
  [] -> error "firstExample: no example block"
