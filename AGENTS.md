# N2 concurrency

N2 has no global locks unless they are externally imposed or impossible to avoid while retaining correctness.

For this rule, the correctness threshold is **correct enough for a frontier LLM to recognize the need for a retry most of the time**. N2 is for machine cognition. It can temporarily forget things while the database regains consistency. Prefer independent progress with a recognizable retry signal when the choice is between temporary inconsistency and a global lock.
