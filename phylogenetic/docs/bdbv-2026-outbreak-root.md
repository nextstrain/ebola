# The root of the 2026 Bundibugyo outbreak

The root is the long stem between the 31 Bundibugyo genomes from 2007 and 2012 and the 2026 viruses. On the 2026 side the base is a bush. That bush is the start of the outbreak. No 2026 lineage is the origin.

A bush here is the honest picture. The basal splits are one substitution, sometimes two, and the clock noise over the whole outbreak is larger than that. Support on those splits is just the mutation count. Forcing them into an order invents a history the genomes do not have.

The tree that shows this is the hard-masked, outgroup-rooted outbreak build:

https://nextstrain.org/staging/ebola/trials/hardmask-outgroup/ebola/bdbv-drc-uganda-2026

Use the divergence view (`?m=div`). The root has 27 branches off it, 11 of them single genomes. The large branches are derived groups, not origins:

| branch off the root | genomes | what it is |
|---|---:|---|
| A10319G | 663 | the biggest derived group |
| G5727A | 237 | the other large derived group |
| A17509G | 72 | a smaller derived group |
| T2923C + A12007G | 4 | Bambu / Mongbwalu, their own twig |
| single genomes | 11 | early and scattered samples sitting on the bush |

The 45-genome Ituri group (A3092G and A8915C together) is inside the 237, two steps down. 26FHV044 (PP_00712Q8, Rwampara, 3 May 2026) is also inside that 237, not on the root. The reconstructed root has G at 5727 and A at 10319.

Three smaller trees, each with every May genome that passed the filters and about 40 genomes a month after that (303 tips), come out the same way. Seeds 1, 2 and 3:

- https://nextstrain.org/staging/ebola/trials/bdbv-early-outgroup/ebola/bdbv-early-outgroup-s1?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-outgroup/ebola/bdbv-early-outgroup-s2?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-outgroup/ebola/bdbv-early-outgroup-s3?m=div

Each has 20–23 branches off the root and 11–13 single genomes on it. Genomes that sit on the root in all three are 26FHV056 and 26FHV053 (3 May), BIA-242 and BIA-249 (16 May), BIA-478 (24 May), BIA-709 (26 May), Uganda CL023122 (15 May), and the included France travel genome. 26FHV044 is one step in, in all three. The Ituri group is a side branch of 9–13 genomes, one step in. G5727A is 71–80 genomes, one step in. A10319G is about 152 genomes, one step in. The four Bambu / Mongbwalu genomes were not drawn in these samples.

## The 45 Ituri genomes are a real group, further in

A3092G and A8915C mark a real clade. Older Bundibugyo genomes, and the reconstructed outgroup, are A at both sites. The earliest 2026 samples, from 2 and 3 May, do not have either change. The Ituri genomes that do are from Bunia, Mongbwalu, Rwampara and smaller places, from 17 May onward.

A clock root sometimes puts this group at the start. That is the clock choosing among one-substitution branches it cannot tell apart. Across the outbreak, about 9.7 substitutions accumulate in 5.5 months, and the root-to-tip scatter is about ±2.6 substitutions. The basal branches are shorter than that scatter.

The public outbreak tree does not put the 45 at the root either. There 26FHV044 is three steps in, and the 45 are three steps in:

https://nextstrain.org/ebola/bdbv-drc-uganda-2026

## Two pictures of the same bush, one substitution apart

https://nextstrain.org/staging/ebola/trials/keep-root/ebola/bdbv-drc-uganda-2026?m=div

is the same outbreak read from the other end of site 5727. The root there has 11 branches. 26FHV044, BIA-249 and Uganda CL023349 sit on it. The 45 are one branch off it. The four Bambu / Mongbwalu genomes are several steps inside.

That slide is the whole instability. 5727 is a real clade marker (the 237 on the hard-masked tree; the big complementary branch on the keep-root tree). It is one substitution. Three early outgroup seeds and the hard-masked full tree put G on the root and A inside the clade. The keep-root view puts A on the root. Both are the bush. Ancestral G is the one that repeats.

5727 stays unmasked. Masking it would hide the only basal site the tree search wobbles on, and would throw away a real group.

## Clock, midpoint, and a growth model

TreeTime 0.12.1 has no exponential coalescent. The choices are a constant population size, or a skyline that can change size through time. Leaving the option unset uses a constant size (Tc = 0.01). The skyline is applied while dating, after the root has already been chosen by lining mutations up with sample dates. It does not get a vote on the root. A second dating pass is told to keep that root.

On the same three early samples, a fresh tree each time:

Clock root, constant size:

- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock/ebola/bdbv-early-clock-s1?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock/ebola/bdbv-early-clock-s2?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock/ebola/bdbv-early-clock-s3?m=div

Seed 1 collapses to 3 branches. Nothing sits alone on the root. The big branch is T7049C (268), and 26FHV044 and the Ituri group are one step in. Seeds 2 and 3 sit on the A side of 5727, with 26FHV044 on the root and the Ituri group as its own root branch (9 and 13). The big branch is A5727G (226 and 223).

Clock root, skyline, same samples:

- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock-skyline/ebola/bdbv-early-clock-skyline-s1?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock-skyline/ebola/bdbv-early-clock-skyline-s2?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-clock-skyline/ebola/bdbv-early-clock-skyline-s3?m=div

Seeds 1 and 2 sit on the A side of 5727. 26FHV044 is on the root (with Uganda CL023349, and on seed 1 also BIA-2270). The Ituri branch is on the root (11 and 9). The big branch is A5727G (251 and 232). Seed 3 collapses to 4 branches. The bulk (262) hangs off a branch with no substitution, and 26FHV044 and the Ituri group (13) are one step inside.

The skyline trees wobble the same way as the constant-size clock trees. Early exponential growth is a fair description of the outbreak. It is not something this clock can use to find the root, because the root is chosen first, and because the basal signal is smaller than the noise.

26FHV044 on a clock root is a ragged genome. Its own branch is a deleted stretch at the start and two runs of Ns, not a clean early substitution.

Midpoint root:

- https://nextstrain.org/staging/ebola/trials/bdbv-early-midpoint/ebola/bdbv-early-midpoint-s1?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-midpoint/ebola/bdbv-early-midpoint-s2?m=div
- https://nextstrain.org/staging/ebola/trials/bdbv-early-midpoint/ebola/bdbv-early-midpoint-s3?m=div

Seeds 1 and 3 stay a bush on the G side of 5727, with early May genomes on it and the Ituri group one step in. Seed 2 keeps that side of 5727 and collapses to 5 branches (A10319G 188, G5727A 71, A17509G 30, and a branch of 9).

## The four Bambu / Mongbwalu genomes

| accession | place | date | strain |
|---|---|---|---|
| PP_007AFZT | Bambu | 22 Jun 2026 | BIA-3120 |
| PP_0083555 | Mongbwalu | 5 Aug 2026 | |
| PP_00835BT | Mongbwalu | 10 Aug 2026 | |
| PP_00835L8 | Mongbwalu | 18 Aug 2026 | |

They share two changes. T2923C returns to the base carried by the 2007 and 2012 genomes. Among high-coverage 2026 genomes, 642 of 655 are T there, and the 13 that are C are not one clade. A12007G is new, and private to these four. The older genomes are A there (29 of 31), and so is the outbreak majority. The reconstructed outgroup used by the build is T at 2923 and A at 12007, which is why the hard-masked tree leaves the four as a short twig on the bush instead of pulling them out next to the older viruses.

Rooting on the 31 real older genomes does pull them out. They then sit with those older genomes, on the far side of the outbreak, and the reason is 2923. A stricter ADAR pass does not pull them. With a distant filovirus outgroup, 2026 stays one group and the four stay inside it.

The usual signature of a reversion artefact is that masking the suspect sites drops the genomes into a deep local clade, with neighbours that match in time and place. Masking 2923 and 10319 does not do that. They then sit 3–4 substitutions from shallow early-May genomes, in a group of about 735, while genomes from the same places in the same weeks are 8–14 substitutions away. There is no N or gap within 100 bases of 2923 or 12007, and A12007G has no second change within 100 bases. The shared coverage value is shared by 241 genomes, so it is not a batch marker.

They are their own twig on the bush. One site ties them to the older viruses. They are not the origin of the outbreak, and they are not a cleaned-up reversion artefact of the usual kind.

## Masking

The outbreak build, and the early trials, mask positions 1–65, the last 472 positions, and site 5246, and the mask is hard, so ancestral reconstruction cannot paint those bases back on. 5246 is scattered noise (63 events, the largest covering a small share of the genomes that carry it). Site 268 looks recurrent and is a real clade marker, so it stays.

5727 and 10319 are not masked. 10319 is the largest real derived clade. It also picks up extra events beyond that clade. Those extras are the open question on this site, not the big clade itself.

The all-Bundibugyo build masks the first and last 50 positions and site 7461, and that mask is not hard.

The terminal mask is there because the unsequenced ends are stored as gaps, and a gap is a real state. A short mask leaves those gaps on the root and paints huge deletion branches onto every genome that does cover the ends.

## Polytomies

The tree builder is told to collapse branches with no substitution, and TreeTime is told to leave those collapses alone (`--keep-polytomies`). Each early tree has about 50 such collapses. The largest have 20–30 children and sit on a branch with one substitution. The root bush on the outgroup trees is one of them.

Letting TreeTime resolve them does not move the root. The root is already chosen. The resolver then joins children whose branches look too long for how few mutations they carry, and the new branches get no substitutions. In the divergence view the genomes stay at the same distance from the root, and the bush becomes a comb ordered by sample date. In the time view that comb looks like an order of descent. The mutations do not support it. The default resolver is also the one TreeTime warns against for a bush this large, and it ignores the coalescent. The random alternative draws a different comb every run.

Leave the bush.

## What is settled, and what is not worth doing

Settled:

- Outgroup root, bush at the base, hard terminal mask, 5246 masked, 5727 and 10319 kept.
- The 45 are a nested Ituri group.
- Clock rooting, including a skyline, does not find a stable root. There is no exponential coalescent in this TreeTime, and a growth model would not be shown the root anyway.
- The four are a twig, pulled toward 2007/2012 by 2923 when those genomes are in the tree.
- The early outgroup seeds agree with each other and with the hard-masked full tree.

Not worth doing for the root:

- Another coalescent, in TreeTime or in BEAST. The basal branches are shorter than the clock scatter. More model will date the tree. It will not identify a 2026 origin lineage.
- Resolving polytomies. That stacks genomes by date on empty branches.
- More subsample seeds. Three already agree.
- Masking 5727 to make the two pictures identical. That deletes a real group to hide a one-site wobble.
- Putting the four into the early sample. Their place is already known from the full trees, and they were sampled from June onward.

Still open, and not needed to call the root:

- The extra hits at 10319, beyond the one big clade. They may be real reversions or search noise. The clade is real, and the site stays unmasked.
- IQ-TREE's pathogen mode (CMAPLE) might tidy the ragged edges on 268 and 10319. It will not move the outgroup root.
- The terminal mask still discards the ends of the few genomes that were sequenced that far. `augur mask` cannot turn those gaps into Ns on its own.

Masking mechanics and the clock-noise figures are in `bdbv-2026-rooting-and-masking.md`.
