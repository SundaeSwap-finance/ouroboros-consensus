{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE TypeApplications #-}

-- | Tests of the node's node-to-client ChainSync server, run through the
-- node's own node-to-client application: what a client gets for each block,
-- and that it gets each CertRB with its endorser block's transactions.
module Test.Consensus.Leios.LocalChainSync.Node (tests) where

import Cardano.Crypto.Hash (Hash (UnsafeHash))
import qualified Codec.CBOR.Write as CBOR
import Codec.Serialise (deserialise)
import Control.Concurrent.Class.MonadSTM
  ( TQueue
  , atomically
  , newTQueueIO
  , readTQueue
  , writeTQueue
  )
import Control.Exception (throwIO, try)
import Control.Monad (foldM, forM_, unless, void)
import Control.Monad.Class.MonadAsync (async, cancel)
import Control.Monad.Class.MonadTimer.SI (threadDelay, timeout)
import Control.Monad.IOSim (IOSim, runSimOrThrow)
import Control.Tracer (nullTracer)
import Data.Bits (shiftR)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as BS8
import qualified Data.ByteString.Lazy as BL
import qualified Data.ByteString.Short as SBS
import Data.Function ((&))
import Data.List (find)
import qualified Data.List.NonEmpty as NE
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (isJust, listToMaybe)
import Ouroboros.Consensus.Block
  ( ChainHash (..)
  , HeaderHash
  , Point (..)
  , Proxy (..)
  , WithOrigin (..)
  , blockHash
  , blockLeiosCert
  , blockPoint
  , blockPrevHash
  , blockRealPoint
  , blockSlot
  , castPoint
  , getHeader
  , pointHash
  )
import Ouroboros.Consensus.Leios.Types
import Ouroboros.Consensus.MiniProtocol.ChainSync.Server
  ( CertRbWithoutEbTxsReason (..)
  , ExnCertRbWithoutEbTxs (..)
  , inlineCertifiedEbTxs
  )
import qualified Ouroboros.Consensus.Network.NodeToClient as NTC
import qualified Ouroboros.Consensus.Storage.ChainDB.API as ChainDB
import Ouroboros.Consensus.Storage.LeiosDB (newLeiosDBInMemory)
import Ouroboros.Consensus.Storage.LeiosDB.API
  ( LeiosDbHandle
  , LeiosDbWriter (..)
  , Promise (..)
  , withWriter
  )
import Ouroboros.Consensus.Storage.Serialisation (EncodeDisk (..))
import qualified Ouroboros.Network.AnchoredFragment as AF
import Ouroboros.Network.Block (Tip)
import Ouroboros.Network.Channel (createConnectedChannels)
import Ouroboros.Network.ConnectionId (ConnectionId (..))
import Ouroboros.Network.Driver.Simple (runPeer)
import Ouroboros.Network.Protocol.ChainSync.Client
  ( ChainSyncClient (..)
  , ClientStIdle (..)
  , ClientStIntersect (..)
  , ClientStNext (..)
  , chainSyncClientPeer
  )
import Test.Consensus.Leios.Committee (certOf)
import Test.Consensus.Leios.NodeUnderTest
import Test.Consensus.Leios.TestBlock
import Test.Tasty
import Test.Tasty.HUnit
import Test.Tasty.QuickCheck

tests :: TestTree
tests =
  testGroup
    "LocalChainSync"
    [ testProperty
        "a client follows the node's chain, getting each CertRB with its endorser block's transactions"
        prop_followsTheNodesChain
    , tests_inlineCertifiedEbTxs
    ]

{-------------------------------------------------------------------------------
  A node-to-client ChainSync client
-------------------------------------------------------------------------------}

-- | What the client gets: a rollback to a point, or a block, decoded as the
-- client would.
type Message = Either (Point LeiosTestBlock) LeiosTestBlock

-- | What the test asks the client to send.
data Request = RequestNextMsg | FindIntersectMsg [Point LeiosTestBlock]

-- | What the client got in reply.
data Reply = GotMessage Message | GotIntersection (Maybe (Point LeiosTestBlock))

-- | A connection to the node's node-to-client ChainSync server, which runs as
-- the node runs it for each connection.
data Conn s = Conn
  { connRequests :: TQueue (IOSim s) Request
  , connReplies :: TQueue (IOSim s) Reply
  , connAwaiting :: Bool
  -- ^ The client asked for the next message, and the node, at its tip, has
  -- not answered yet.
  , connClose :: IOSim s ()
  }

-- | Open a connection: run the node's server and a client the test drives.
connect :: NodeUnderTest (IOSim s) -> IOSim s (Conn s)
connect node = do
  requests <- newTQueueIO
  replies <- newTQueueIO
  (clientChannel, serverChannel) <- createConnectedChannels
  server <-
    async $
      NTC.aChainSyncServer (nodeToClientApps node) (ConnectionId () ()) serverChannel
  client <-
    async $
      runPeer
        nullTracer
        (NTC.cChainSyncCodec (NTC.identityCodecs @_ @LeiosTestBlock))
        clientChannel
        (chainSyncClientPeer (drivenClient requests replies))
  pure
    Conn
      { connRequests = requests
      , connReplies = replies
      , connAwaiting = False
      , connClose = cancel client >> cancel server
      }

-- | A client that sends what the test asks, and passes on what it gets.
drivenClient ::
  TQueue (IOSim s) Request ->
  TQueue (IOSim s) Reply ->
  ChainSyncClient (Serialised LeiosTestBlock) (Point LeiosTestBlock) (Tip LeiosTestBlock) (IOSim s) ()
drivenClient requests replies = idle
 where
  idle =
    ChainSyncClient $
      atomically (readTQueue requests) >>= \case
        RequestNextMsg ->
          pure $
            SendMsgRequestNext
              (pure ())
              ClientStNext
                { recvMsgRollForward = \(Serialised bytes) _tip -> reply (GotMessage (Right (deserialise bytes)))
                , recvMsgRollBackward = \pt _tip -> reply (GotMessage (Left pt))
                }
        FindIntersectMsg points ->
          pure $
            SendMsgFindIntersect
              points
              ClientStIntersect
                { recvMsgIntersectFound = \pt _tip -> reply (GotIntersection (Just pt))
                , recvMsgIntersectNotFound = \_tip -> reply (GotIntersection Nothing)
                }

  reply r = ChainSyncClient $ atomically (writeTQueue replies r) >> runChainSyncClient idle

disconnect :: Conn s -> IOSim s ()
disconnect = connClose

-- | Offer the client's chain, newest first. Where the node's chain meets it,
-- if anywhere.
findIntersect ::
  Conn s -> [Point LeiosTestBlock] -> IOSim s (Maybe (Point LeiosTestBlock), Conn s)
findIntersect conn points
  | connAwaiting conn = error "findIntersect: the client is waiting for the node's chain to change"
  | otherwise = do
      atomically $ writeTQueue (connRequests conn) (FindIntersectMsg points)
      atomically (readTQueue (connReplies conn)) >>= \case
        GotIntersection found -> pure (found, conn)
        GotMessage _ -> error "findIntersect: got a message"

-- | Ask for the next message. At the node's tip, wait a second for the node's
-- chain to change, and give 'Nothing' if it doesn't.
requestNext :: Conn s -> IOSim s (Maybe Message, Conn s)
requestNext conn = do
  unless (connAwaiting conn) $
    atomically $
      writeTQueue (connRequests conn) RequestNextMsg
  timeout 1 (atomically (readTQueue (connReplies conn))) >>= \case
    Nothing -> pure (Nothing, conn{connAwaiting = True})
    Just (GotMessage msg) -> pure (Just msg, conn{connAwaiting = False})
    Just (GotIntersection _) -> error "requestNext: got an intersection"

{-------------------------------------------------------------------------------
  Scenarios
-------------------------------------------------------------------------------}

-- | Blocks the node adds, in order, with the client's steps in between. The
-- LeiosDB holds every endorser block a block announces, with its
-- transactions, before the node starts.
data Scenario = Scenario
  { scEbs :: Map LeiosPoint (EndorserBlock, [BS.ByteString])
  -- ^ Each endorser block, and its transactions.
  , scAnnounced :: Map (HeaderHash LeiosTestBlock) LeiosPoint
  -- ^ The endorser block each block announces, if any.
  , scSteps :: [Step]
  }

data Step
  = -- | The node adds this block, whose predecessor it already has.
    AddBlock LeiosTestBlock
  | -- | The client asks for this many messages.
    RequestNext Int
  | -- | The client reconnects, offering its chain from this many blocks back
    -- from its tip.
    Reconnect Int

instance Show Scenario where
  show Scenario{scAnnounced, scSteps} = unlines (map showStep scSteps)
   where
    -- Without the certificate, which is long and says nothing here.
    showStep = \case
      AddBlock blk ->
        unwords $
          ["AddBlock", show (blockPoint blk)]
            <> ["certifies" | isJust (blockLeiosCert blk)]
            <> ["announces" | Map.member (blockHash blk) scAnnounced]
      RequestNext n -> "RequestNext " <> show n
      Reconnect n -> "Reconnect " <> show n

-- | A tree of up to 10 blocks with forks, added parents first, with the
-- client's steps after each block. As k is 10, the node can switch to any
-- fork.
genScenario :: Gen Scenario
genScenario = do
  n <- choose (1, 10)
  (blocks, scEbs, scAnnounced) <- genBlockTree n
  scSteps <- concat <$> mapM (\blk -> (AddBlock blk :) <$> genClientSteps) blocks
  pure Scenario{scEbs, scAnnounced, scSteps}
 where
  genClientSteps = do
    requests <- frequency [(2, pure []), (3, (: []) . RequestNext <$> choose (1, 3))]
    reconnects <- frequency [(5, pure []), (1, (: []) . Reconnect <$> choose (0, 4))]
    pure (requests <> reconnects)

-- | A tree of this many blocks, parents first, the endorser blocks they
-- announce, and which block announces which.
--
-- A block's parent is usually one of the three newest blocks, so the tree has
-- short forks. A block whose parent announces an endorser block usually
-- certifies it. Any block may announce one, with one to three transactions.
genBlockTree ::
  Int ->
  Gen
    ( [LeiosTestBlock]
    , Map LeiosPoint (EndorserBlock, [BS.ByteString])
    , Map (HeaderHash LeiosTestBlock) LeiosPoint
    )
genBlockTree = go [] Map.empty Map.empty Map.empty 0 0
 where
  -- added: the blocks so far, newest first
  -- ebs: the announced endorser blocks
  -- announced: the endorser block each block announces
  -- children: how many children each block has, so siblings get different hashes
  -- roots: how many blocks start at genesis, so each gets a different hash
  -- key: the next unused number, for endorser block hashes and transactions
  go added ebs announced _ _ _ 0 = pure (reverse added, ebs, announced)
  go added ebs announced children roots key n = do
    parent <-
      frequency $
        (1, pure Nothing)
          : [(4, Just <$> elements (take 3 added)) | not (null added)]
            <> [(2, Just <$> elements added) | not (null added)]
    let base = case parent of
          Nothing -> firstLeiosBlock (roots + 1)
          Just p ->
            iterate forkLeiosBlock (successorLeiosBlock p)
              !! Map.findWithDefault 0 (blockHash p) children
        children' = maybe id (\p -> Map.insertWith (+) (blockHash p) 1) parent children
        roots' = maybe (roots + 1) (const roots) parent
    certifies <- case parent of
      Just p | Map.member (blockHash p) announced -> frequency [(3, pure True), (1, pure False)]
      _ -> pure False
    let withCert = case parent of
          Just p | certifies -> setLeiosCert (certOf (rbHash p) [0, 1, 2]) base
          _ -> base
    announces <- arbitrary
    nTxs <- choose (1, 3)
    let txs = [SBS.fromShort (numbered (key + i)) | i <- [1 .. nTxs]]
        eb = endorserBlockFromTxBytes (NE.fromList txs)
        point = MkLeiosPoint (blockSlot base) (UnsafeHash (numbered key))
        blk
          | announces = setAnnouncement (pointEbHash point) (encodeEndorserBlockSize eb) withCert
          | otherwise = withCert
        (ebs', announced')
          | announces = (Map.insert point (eb, txs) ebs, Map.insert (blockHash blk) point announced)
          | otherwise = (ebs, announced)
    go (blk : added) ebs' announced' children' roots' (key + nTxs + 1) (n - 1)

  rbHash = toRankingBlockHash (Proxy @LeiosTestBlock) . blockHash

-- | 32 bytes, different for each number.
numbered :: Int -> SBS.ShortByteString
numbered i = SBS.pack (replicate 24 0 <> [fromIntegral (i `shiftR` s) | s <- [56, 48 .. 0]])

-- | Write each endorser block, with its transactions.
writeEbs :: LeiosDbHandle (IOSim s) -> Map LeiosPoint (EndorserBlock, [BS.ByteString]) -> IOSim s ()
writeEbs leiosDb ebs = withWriter leiosDb $ \writer ->
  forM_ (Map.toList ebs) $ \(point, (eb, txs)) -> do
    void $ await =<< writeEbBody writer point eb mempty mempty
    void $ await =<< writeTxs writer point (Map.fromList (zip [0 ..] txs))

-- | Run a node whose LeiosDB holds the scenario's endorser blocks, once the
-- slots of the blocks have passed, so none is from the future.
withScenarioNode :: Scenario -> (NodeUnderTest (IOSim s) -> IOSim s a) -> IOSim s a
withScenarioNode scenario k = do
  leiosDb <- newLeiosDBInMemory
  writeEbs leiosDb (scEbs scenario)
  withNodeOver leiosDb $ \node -> threadDelay 20 >> k node

-- | The blocks of the scenario, by hash.
scenarioBlocks :: Scenario -> Map (HeaderHash LeiosTestBlock) LeiosTestBlock
scenarioBlocks Scenario{scSteps} = Map.fromList [(blockHash blk, blk) | AddBlock blk <- scSteps]

-- | Add a block of the scenario after its predecessor.
addBlock :: NodeUnderTest (IOSim s) -> Scenario -> LeiosTestBlock -> IOSim s ()
addBlock node scenario blk = addBlocksAfter node predecessor [blk]
 where
  predecessor = case blockPrevHash blk of
    GenesisHash -> Origin
    BlockHash h -> NotOrigin (scenarioBlocks scenario Map.! h)

{-------------------------------------------------------------------------------
  Following the node's chain
-------------------------------------------------------------------------------}

-- | For any scenario, a node-to-client client:
--
-- * gets each CertRB with exactly its endorser block's transactions,
-- * gets every other block as the node stores it,
-- * rolls back only to a point on its chain, and gets only blocks that extend
--   it, and
-- * ends with the node's chain.
prop_followsTheNodesChain :: Property
prop_followsTheNodesChain =
  checkCoverage $ forAll genScenario $ \scenario ->
    let Outcome{oFailures, oLabels, oClientChain, oNodeChain} = runSimOrThrow (runScenario scenario)
     in conjoin
          [ counterexample (unlines oFailures) (null oFailures)
          , counterexample "the client's chain is not the node's" $ oClientChain === oNodeChain
          ]
          & tabulate "events" oLabels
          & cover 10 ("rollback" `elem` oLabels) "the client rolled back"
          & cover 30 ("CertRB" `elem` oLabels) "the client got a CertRB"
          & cover 5 ("reconnect" `elem` oLabels) "the client reconnected"
          & cover
            3
            ("CertRB after intersecting at its announcer" `elem` oLabels)
            "the client intersected at a block announcing an endorser block, then got the CertRB"

data Outcome = Outcome
  { oFailures :: [String]
  , oLabels :: [String]
  , oClientChain :: [Point LeiosTestBlock]
  -- ^ Oldest first.
  , oNodeChain :: [Point LeiosTestBlock]
  -- ^ Oldest first.
  }

-- | The client, as the scenario runs.
data Client s = Client
  { cConn :: Conn s
  , cChain :: [Point LeiosTestBlock]
  -- ^ Newest first.
  , cFailures :: [String]
  -- ^ Newest first.
  , cLabels :: [String]
  -- ^ Newest first.
  , cIntersected :: Maybe (Point LeiosTestBlock)
  -- ^ Where the client last intersected, until it gets a block.
  }

-- | Run the scenario with a client that starts with no blocks, then let the
-- client catch up with the node.
runScenario :: Scenario -> IOSim s Outcome
runScenario scenario@Scenario{scSteps} =
  withScenarioNode scenario $ \node -> do
    conn <- connect node
    let client0 =
          Client{cConn = conn, cChain = [], cFailures = [], cLabels = [], cIntersected = Nothing}
    client <- foldM (step node) client0 scSteps >>= catchUp
    disconnect (cConn client)
    nodeChain <-
      map (castPoint . blockPoint) . AF.toOldestFirst
        <$> atomically (ChainDB.getCurrentChain (nodeChainDB node))
    pure
      Outcome
        { oFailures = reverse (cFailures client)
        , oLabels = reverse (cLabels client)
        , oClientChain = reverse (cChain client)
        , oNodeChain = nodeChain
        }
 where
  step node client = \case
    AddBlock blk -> client <$ addBlock node scenario blk
    RequestNext n -> foldM (\c _ -> snd <$> next c) client [1 .. n]
    Reconnect back -> do
      disconnect (cConn client)
      conn <- connect node
      -- Then genesis, so there is always an intersection.
      (found, conn') <- findIntersect conn (take 3 (drop back (cChain client)) <> [GenesisPoint])
      pure
        client
          { cConn = conn'
          , cChain = maybe [] (\pt -> dropWhile (/= pt) (cChain client)) found
          , cLabels = "reconnect" : cLabels client
          , cIntersected = found
          }

  -- Ask until the client is at the node's tip and the node's chain stays.
  catchUp client =
    next client >>= \case
      (False, client') -> pure client'
      (True, client') -> catchUp client'

  -- Ask for one message, and check it. Whether there was one.
  next client = do
    (mMsg, conn) <- requestNext (cConn client)
    pure $ case mMsg of
      Nothing -> (False, client{cConn = conn})
      Just msg -> (True, receive msg client{cConn = conn})

  receive msg client = case msg of
    Left pt ->
      client
        { cChain = dropWhile (/= pt) (cChain client)
        , cFailures =
            [ "rolled back to " <> show pt <> ", which is not on the client's chain"
            | pt /= GenesisPoint
            , pt `notElem` cChain client
            ]
              <> cFailures client
        , cLabels =
            ["rollback" | not (null (cChain client)), take 1 (cChain client) /= [pt]] <> cLabels client
        }
    Right blk ->
      client
        { cChain = blockPoint blk : cChain client
        , cFailures = checkBlock blk (cChain client) <> cFailures client
        , cLabels =
            ["CertRB" | isJust (blockLeiosCert blk)]
              <> [ "CertRB after intersecting at its announcer"
                 | isJust (blockLeiosCert blk)
                 , fmap pointHash (cIntersected client) == Just (blockPrevHash blk)
                 ]
              <> cLabels client
        , cIntersected = Nothing
        }

  checkBlock blk chain =
    [ "sent " <> show (blockPoint blk) <> ", which does not extend the client's chain"
    | blockPrevHash blk /= maybe GenesisHash pointHash (listToMaybe chain)
    ]
      <> case Map.lookup (blockHash blk) (scenarioBlocks scenario) of
        Nothing -> ["sent " <> show (blockPoint blk) <> ", which the node never had"]
        Just stored
          | isJust (blockLeiosCert stored) ->
              [ "the CertRB at " <> show (blockPoint blk) <> " does not have its endorser block's transactions"
              | blk /= stored{ltbTxs = ebTxsCertifiedBy stored}
              ]
          | otherwise ->
              ["the block at " <> show (blockPoint blk) <> " is not as stored" | blk /= stored]

  -- The transactions of the endorser block the block's predecessor announced.
  ebTxsCertifiedBy blk = case blockPrevHash blk of
    GenesisHash -> []
    BlockHash h ->
      maybe [] snd $ Map.lookup h (scAnnounced scenario) >>= (`Map.lookup` scEbs scenario)

{-------------------------------------------------------------------------------
  Preparing one block
-------------------------------------------------------------------------------}

tests_inlineCertifiedEbTxs :: TestTree
tests_inlineCertifiedEbTxs =
  testGroup
    "inlineCertifiedEbTxs"
    [ testCase "a block without a certificate is sent as stored, without decoding it" $ do
        got <-
          inlineCertifiedEbTxs
            LeiosTestBlockConfig
            LeiosTestCodecConfig
            (\_ -> throwIO $ userError "a header was looked up")
            noResolver
            (blockPoint announcer)
            (getHeader plain)
            notBytes
        got @?= notBytes
    , testCase "a CertRB is sent with the endorser block's transactions" $ do
        got <- send (resolveTo storedEb) (blockPoint announcer) (encode certRb)
        got @?= encode certRb{ltbTxs = [tx]}
    , testCase "a CertRB first in the chain throws NoAnnouncement" $
        expectReason (== NoAnnouncement) $
          send noResolver GenesisPoint (encode certRb)
    , testCase "a CertRB after a block that announced nothing throws NoAnnouncement" $
        expectReason (== NoAnnouncement) $
          send noResolver (blockPoint plain) (encode certRb)
    , testCase "a CertRB after a block whose header is not found throws NoAnnouncement" $
        expectReason (== NoAnnouncement) $
          send noResolver (blockPoint unknownAnnouncer) (encode certRb)
    , testCase "a CertRB whose endorser block is not stored throws EbNotFound" $
        expectReason (== EbNotFound announcement) $
          send (\_ -> pure Nothing) (blockPoint announcer) (encode certRb)
    , testCase "a CertRB that does not decode throws Undecodable" $
        expectReason (\case Undecodable{} -> True; _ -> False) $
          send noResolver (blockPoint announcer) notBytes
    ]
 where
  -- What 'inlineCertifiedEbTxs' sends for 'certRb', stored as these bytes,
  -- after the block at the given point. Only the headers of 'announcer' and
  -- 'plain' are found.
  send resolveEb prev =
    inlineCertifiedEbTxs
      LeiosTestBlockConfig
      LeiosTestCodecConfig
      (\rpt -> pure $ getHeader <$> find ((== rpt) . blockRealPoint) [announcer, plain])
      resolveEb
      prev
      (getHeader certRb)

  -- A block that announces an endorser block, at 'announcement'.
  announcer = setAnnouncement (pointEbHash announcement) (encodeEndorserBlockSize eb) (firstLeiosBlock 1)
  -- A block that announces nothing.
  plain = firstLeiosBlock 2
  -- A block that announces an endorser block, but whose header is never found.
  unknownAnnouncer = setAnnouncement (pointEbHash announcement) (encodeEndorserBlockSize eb) (firstLeiosBlock 3)
  certRb =
    setLeiosCert
      (certOf (toRankingBlockHash (Proxy @LeiosTestBlock) (blockHash announcer)) [0, 1, 2])
      (successorLeiosBlock announcer)

  announcement = MkLeiosPoint (blockSlot (firstLeiosBlock 1)) (UnsafeHash (numbered 1))
  tx = BS.replicate 10 1
  eb = endorserBlockFromTxBytes (NE.singleton tx)
  storedEb =
    MkSerialisedEndorserBlock
      { serialisedEndorsement = Serialised mempty
      , serialisedTransactions = [MkLeiosTx tx]
      }

  -- A lookup that has this endorser block at 'announcement', and no other.
  resolveTo found requested = pure $ if requested == announcement then Just found else Nothing
  -- A lookup the test does not expect to be called.
  noResolver _ = throwIO $ userError "the lookup was called"

  -- The block as the ChainDB stores it.
  encode = Serialised . CBOR.toLazyByteString . encodeDisk LeiosTestCodecConfig
  -- Bytes that are not a block.
  notBytes = Serialised (BL.fromStrict (BS8.pack "not a block"))

-- | That the action throws 'ExnCertRbWithoutEbTxs' with a reason the predicate
-- accepts.
expectReason :: (CertRbWithoutEbTxsReason -> Bool) -> IO a -> IO ()
expectReason isExpected action =
  try @(ExnCertRbWithoutEbTxs LeiosTestBlock) action >>= \case
    Left e
      | isExpected (certRbReason e) -> pure ()
      | otherwise -> assertFailure $ "unexpected reason: " <> show (certRbReason e)
    Right _ -> assertFailure "expected ExnCertRbWithoutEbTxs"
