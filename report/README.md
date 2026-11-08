# report

Team deadline **Sat 7 Nov 2026** (drafts by Fri 6 Nov); official submission Fri 13 Nov 2026. One file per section, written by the section owner and merged through PRs;
@thien-nhat assembles the final PDF (issue #28).

| Section | Owner | Issue |
|---|---|---|
| 1. Context, stakeholders, data usage needs, 8 BRs | Trịnh Hoàng Anh | #8 |
| 2. Data sources and data characteristics | Trịnh Hoàng Anh | #8 |
| 3. Data engineering solution and technologies (solution B subsection by @banhca02) | @vutranquangminh | #14, #21 |
| 4. Application: the four user pages and how each BR is demoed | @thien-nhat | #28 |
| 5. Evaluation: correctness, performance, effectiveness, A vs B | @banhca02 | #21 |
| 6. Conclusion | @thien-nhat | #28 |

Submission file names: `CH01_Group08_Report.pdf`, `CH01_Group08_Slides.pdf`, `CH01_Group08_Video.mp4`.
The video stays out of git (GitHub rejects files over 100 MB); link it from the release.
Cite AI assistance from `docs/reference/03-ai-usage.md` in the references.

## Drafts for #21 (awaiting peer review and measured results)

- [Solution B subsection for section 3](section-03-solution-b.md) — section #14
  owner integrates this subsection into the main architecture narrative.
- [Section 5: evaluation](section-05-evaluation.md) — ten criteria and the
  current BLOCKED A/B status; replace with measured #20 results only after
  checking the raw evidence in `eval/results/` and approval of plan #32.
- [Evaluation slide outline](evaluation-slides.md) and
  [video narration](evaluation-video-script.md) — inputs for #28, not finished
  slides or a recorded video.

**Peer-review checklist (one teammate required before merging #21):** verify
that every criterion matches the approved plan #32; verify the change from
hourly Hive to scheduled Spark `AvailableNow` is explained; confirm that
`BLOCKED` is not presented as a measurement or PASS; validate links to raw A/B
evidence and the Java implementation after integration; coordinate insertion
of subsection 3.x with the #14 owner. Review status: **not yet confirmed**.
