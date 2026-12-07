"""Live batch rebuild: the shared batch job, refusing any non-live cutoff."""

from functools import partial

from streaming.quality_batch import main as batch_main

main = partial(batch_main, dataset="live")

if __name__ == "__main__":
    raise SystemExit(main())
