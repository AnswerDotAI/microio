<!-- do not remove -->

## 0.1.9

### Bug Fixes

- Deliver exceptions sent through object channels as data ([#9](https://github.com/AnswerDotAI/microio/pull/9)), thanks to [@jph00](https://github.com/jph00)


## 0.1.8

### Bug Fixes

- Report startup failures even when they wake a waiting client ([#8](https://github.com/AnswerDotAI/microio/pull/8)), thanks to [@jph00](https://github.com/jph00)


## 0.1.7

### Bug Fixes

- Deliver accepted messages before closing the channel ([#7](https://github.com/AnswerDotAI/microio/pull/7)), thanks to [@jph00](https://github.com/jph00)


## 0.1.6

### Bug Fixes

- Let concurrent actors cancel cleanly before a handler calls release ([#6](https://github.com/AnswerDotAI/microio/pull/6)), thanks to [@jph00](https://github.com/jph00)


## 0.1.5

### Bug Fixes

- Keep cancellation inside its scope ([#5](https://github.com/AnswerDotAI/microio/pull/5)), thanks to [@jph00](https://github.com/jph00)


## 0.1.4

### New Features

- Add PriorityMailbox: priority-ordered mailbox with FIFO tie-breaks, optional gate filter, and a floor to park low-priority items ([#4](https://github.com/AnswerDotAI/microio/issues/4))


## 0.1.3

### Bugs Squashed

- Guard `_cancel_group` against closed/absent event loop ([#3](https://github.com/AnswerDotAI/microio/pull/3)), thanks to [@PiotrCzapla](https://github.com/PiotrCzapla)


## 0.1.1

### New Features

- Add ScopeGroup, WorkTracker, and concurrent ActorCore mode ([#2](https://github.com/AnswerDotAI/microio/issues/2))
- Add `max_items` to `drain_nowait`; make CancelScope.cancel wake-aware and re-cancel late entries ([#1](https://github.com/AnswerDotAI/microio/issues/1))


## 0.1.0

- Init release
