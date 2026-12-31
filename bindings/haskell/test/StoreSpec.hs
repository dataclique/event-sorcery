module StoreSpec (spec) where

import Control.Exception (bracket)
import Data.Bits (finiteBitSize, shiftL, shiftR, (.|.))
import Data.ByteString qualified as ByteString
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Text.Encoding qualified as Text
import Data.Word (Word8)
import Event.Sorcery.Aggregate (
  DecodeCause (DecodeCause),
  Dispatches (..),
  Effect (..),
  EventSourced (..),
  EventVersion (EventVersion),
  SchemaVersion (SchemaVersion),
  dispatchJobId,
 )
import Event.Sorcery.Dispatch (DispatchOutcome, kickoff)
import Event.Sorcery.Engine (
  OpenOptions (OpenOptions),
  closeStore,
  openStore,
 )
import Event.Sorcery.Job (
  Job (..),
  JobDecodeError (JobDecodeError),
  JobId,
  JobInstant (JobInstant),
  JobKind (JobKind),
  PollLimit (PollLimit),
  jobIdText,
  mkJobId,
  pollJobs,
 )
import Event.Sorcery.Snapshot qualified as Snapshot
import Event.Sorcery.Store (
  StoreError (..),
  executeCommand,
  loadEntity,
  mkStore,
  snapshotEntity,
 )
import Event.Sorcery.Stream (streamKey, streamKeyIdentity)
import Test.Hspec (Spec, expectationFailure, it, shouldBe)
import Prelude (
  Either (..),
  Eq,
  Int,
  Maybe (..),
  Show,
  div,
  error,
  fmap,
  fromInteger,
  fromIntegral,
  maxBound,
  minBound,
  otherwise,
  pure,
  toInteger,
  ($),
  (+),
  (-),
  (<),
  (==),
  (>),
  (||),
 )


spec :: Spec
spec = do
  it "round trips signed event amounts without truncation" $ do
    let roundTrip amount = decodeEvent @Account (encodeEvent @Account (FundsDeposited amount))
    roundTrip 256 `shouldBe` Right (FundsDeposited 256)
    roundTrip minBound `shouldBe` Right (FundsDeposited minBound)
    roundTrip maxBound `shouldBe` Right (FundsDeposited maxBound)
    decodeEvent @Account (ByteString.pack [1, 42])
      `shouldBe` Left invalidEventEncoding
  it "rejects balance overflow in either direction" $ do
    evolve (Account maxBound) (FundsDeposited 1) `shouldBe` Left BalanceOverflow
    evolve (Account minBound) (FundsDeposited (-1)) `shouldBe` Left BalanceOverflow
  sharedEngineSpec


sharedEngineSpec :: Spec
sharedEngineSpec = it "executes typed commands against the shared engine" $ do
  let release (Left _) = pure ()
      release (Right engine) = do
        closed <- closeStore engine
        closed `shouldBe` Right ()
  bracket (openStore (OpenOptions "sqlite::memory:" 5000 1 1)) release $ \case
    Left _ -> expectationFailure "failed to open the shared engine"
    Right engine -> do
      let store = mkStore engine (pure jobIdentifier)
          key = streamKey @Account AccountId

      initially <- loadEntity store key
      emptySnapshot <- snapshotEntity store key
      openedAccount <- executeCommand store key (OpenAccount 10)
      deposited <- executeCommand store key (Deposit 5)
      snapshotted <- snapshotEntity store key
      afterSnapshotDeposit <- executeCommand store key (Deposit 7)
      reloaded <- loadEntity store key
      invalidEvent <- executeCommand store key EmitInvalidEvent
      afterInvalidEvent <- loadEntity store key
      dispatched <- executeCommand store key SendWelcome
      jobs <- pollJobs engine kind (JobInstant 1) (PollLimit 10)
      rejected <- executeCommand store key (OpenAccount 20)
      afterRejection <- loadEntity store key
      corrupted <-
        Snapshot.storeSnapshot
          engine
          ( Snapshot.snapshotWrite
              (streamKeyIdentity key)
              4
              (ByteString.pack [255, 255])
          )
      corruptedLoad <- loadEntity store key
      discarded <- Snapshot.discardSnapshot engine (streamKeyIdentity key)
      recovered <- loadEntity store key

      initially `shouldBe` Right Nothing
      emptySnapshot `shouldBe` Right Nothing
      openedAccount `shouldBe` Right (Account 10)
      deposited `shouldBe` Right (Account 15)
      snapshotted `shouldBe` Right (Just (Account 15))
      afterSnapshotDeposit `shouldBe` Right (Account 22)
      reloaded `shouldBe` Right (Just (Account 22))
      invalidEvent
        `shouldBe` Left (StoreDecisionRejected AccountAlreadyOpened)
      afterInvalidEvent `shouldBe` Right (Just (Account 22))
      dispatched `shouldBe` Right (Account 22)
      jobs `shouldBe` Right [jobIdentifier]
      rejected `shouldBe` Left (StoreCommandRejected AlreadyOpen)
      afterRejection `shouldBe` Right (Just (Account 22))
      corrupted `shouldBe` Right (Snapshot.SnapshotVersion 2)
      corruptedLoad
        `shouldBe` Left
          ( StoreSnapshotDecodeFailed
              4
              (DecodeCause "invalid account snapshot")
          )
      discarded `shouldBe` Right ()
      recovered `shouldBe` Right (Just (Account 22))


newtype Account = Account Int
  deriving stock (Eq, Show)


data AccountId = AccountId


data AccountCommand
  = OpenAccount Int
  | Deposit Int
  | EmitInvalidEvent
  | SendWelcome
  | SettleWelcome (DispatchOutcome SendWelcomeEmail)


data AccountEvent
  = AccountOpened Int
  | FundsDeposited Int
  | WelcomeRequested JobId
  deriving stock (Eq, Show)


data AccountCommandError = AlreadyOpen
  deriving stock (Eq, Show)


data AccountApplyError
  = AccountAlreadyOpened
  | DepositBeforeOpen
  | BalanceOverflow
  deriving stock (Eq, Show)


data SendWelcomeEmail = SendWelcomeEmail
  deriving stock (Eq, Show)


instance Job SendWelcomeEmail where
  type JobType SendWelcomeEmail = "send-welcome-email"


  encodeJob _ = ByteString.empty
  decodeJob bytes
    | bytes == ByteString.empty = Right SendWelcomeEmail
    | otherwise = Left (JobDecodeError "invalid welcome job")


instance Dispatches Account SendWelcomeEmail where
  injectDispatchIntent intent = WelcomeRequested (dispatchJobId intent)
  injectDispatchOutcome = SettleWelcome


instance EventSourced Account where
  type EntityId Account = AccountId
  type Command Account = AccountCommand
  type Event Account = AccountEvent
  type CommandError Account = AccountCommandError
  type ApplyError Account = AccountApplyError
  type Jobs Account = '[SendWelcomeEmail]


  aggregateType _ = "account"
  encodeEntityId AccountId = "account-1"
  eventType (AccountOpened _) = "account-opened"
  eventType (FundsDeposited _) = "funds-deposited"
  eventType (WelcomeRequested _) = "welcome-requested"
  eventVersion _ = EventVersion "1"
  schemaVersion _ = SchemaVersion 1
  encodeEvent (AccountOpened amount) =
    ByteString.cons 0 (encodeSnapshot (Account amount))
  encodeEvent (FundsDeposited amount) =
    ByteString.cons 1 (encodeSnapshot (Account amount))
  encodeEvent (WelcomeRequested identifier) =
    ByteString.cons 2 (Text.encodeUtf8 (jobIdText identifier))
  decodeEvent bytes = case ByteString.uncons bytes of
    Just (0, amount) -> decodeAmount AccountOpened amount
    Just (1, amount) -> decodeAmount FundsDeposited amount
    Just (2, encodedIdentifier) -> decodeWelcome encodedIdentifier
    _ -> Left invalidEventEncoding
  encodeSnapshot (Account balance) =
    ByteString.pack (fmap (balanceByte balance) snapshotByteOffsets)
  decodeSnapshot bytes
    | ByteString.length bytes == snapshotByteWidth =
        Right (Account (ByteString.foldl' appendBalanceByte 0 bytes))
    | otherwise = Left (DecodeCause "invalid account snapshot")
  originate (AccountOpened amount) = Right (Account amount)
  originate _ = Left DepositBeforeOpen
  evolve _ (AccountOpened _) = Left AccountAlreadyOpened
  evolve (Account balance) (FundsDeposited amount)
    | total < toInteger (minBound :: Int) || total > toInteger (maxBound :: Int) =
        Left BalanceOverflow
    | otherwise = Right (Account (fromInteger total))
    where
      total = toInteger balance + toInteger amount
  evolve account (WelcomeRequested _) = Right account
  initialize (OpenAccount amount) = Right (Events (AccountOpened amount :| []))
  initialize _ = Left AlreadyOpen
  transition _ (OpenAccount _) = Left AlreadyOpen
  transition _ (Deposit amount) = Right (Events (FundsDeposited amount :| []))
  transition _ EmitInvalidEvent = Right (Events (AccountOpened 99 :| []))
  transition _ SendWelcome = Right (Dispatch (kickoff SendWelcomeEmail))
  transition _ (SettleWelcome _) = Left AlreadyOpen


-- | Bit offsets of the big-endian snapshot balance, most significant first.
snapshotByteOffsets :: [Int]
snapshotByteOffsets = [finiteBitSize (0 :: Int) - 8, finiteBitSize (0 :: Int) - 16 .. 0]


snapshotByteWidth :: Int
snapshotByteWidth = finiteBitSize (0 :: Int) `div` 8


balanceByte :: Int -> Int -> Word8
balanceByte balance offset = fromIntegral (shiftR balance offset)


appendBalanceByte :: Int -> Word8 -> Int
appendBalanceByte accumulated byte = shiftL accumulated 8 .|. fromIntegral byte


decodeAmount
  :: (Int -> AccountEvent)
  -> ByteString.ByteString
  -> Either DecodeCause AccountEvent
decodeAmount constructor bytes = case decodeSnapshot @Account bytes of
  Right (Account amount) -> Right (constructor amount)
  Left _ -> Left invalidEventEncoding


decodeWelcome :: ByteString.ByteString -> Either DecodeCause AccountEvent
decodeWelcome bytes = case Text.decodeUtf8' bytes of
  Left _ -> Left invalidEventEncoding
  Right encodedIdentifier -> case mkJobId encodedIdentifier of
    Just identifier -> Right (WelcomeRequested identifier)
    Nothing -> Left invalidEventEncoding


invalidEventEncoding :: DecodeCause
invalidEventEncoding = DecodeCause "invalid account event"


jobIdentifier :: JobId
jobIdentifier = case mkJobId "01ARZ3NDEKTSV4RRFFQ69G5FAV" of
  Just identifier -> identifier
  Nothing -> error "valid test job identifier was rejected"


kind :: JobKind
kind = JobKind "send-welcome-email"
