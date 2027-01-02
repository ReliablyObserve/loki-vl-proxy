package main

import "fmt"

// ---- branches --------------------------------------------------------------

func (b *bot) refExists(branch string) (bool, error) {
	return b.ghOK("api", fmt.Sprintf("repos/%s/git/ref/heads/%s", b.slug, branch))
}

// deleteBranch removes the branch if it is there.
func (b *bot) deleteBranch(branch string) error {
	_, err := b.ghOK("api", "-X", "DELETE", fmt.Sprintf("repos/%s/git/refs/heads/%s", b.slug, branch))
	return err
}

func (b *bot) createBranch(branch, sha string) error {
	_, err := b.gh("api", "-X", "POST", fmt.Sprintf("repos/%s/git/refs", b.slug), "-f", "ref=refs/heads/"+branch,
		"-f", "sha="+sha)
	return err
}

// commit makes a signed API commit of files on top of base, on a branch that is created for it.
func (b *bot) commit(branch, base, message string, files []string) (string, error) {
	args := append([]string{"bash", b.commitScript, b.slug, branch, base, message}, files...)
	return b.output(b.repo, b.ghEnv(), args...)
}

// publishBranch puts a commit of files on top of base on branch.
//
// The commit is made on the temporary branch tmp off base, then branch is created at it, or moved to it in one
// step. recreated is true when the branch had to be deleted and created again (GitHub then closes its pull
// request).
func (b *bot) publishBranch(branch, base, message, tmp string, files []string) (sha string, recreated bool, err error) {
	if err := b.deleteBranch(tmp); err != nil {
		return "", false, err
	}
	if sha, err = b.commit(tmp, base, message, files); err != nil {
		return "", false, err
	}
	defer func() {
		if derr := b.deleteBranch(tmp); derr != nil {
			err = derr
		}
	}()
	exists, err := b.refExists(branch)
	if err != nil {
		return sha, false, err
	}
	if !exists {
		return sha, false, b.createBranch(branch, sha)
	}
	moved, err := b.ghOK("api", "-X", "PATCH", fmt.Sprintf("repos/%s/git/refs/heads/%s", b.slug, branch),
		"-f", "sha="+sha, "-F", "force=true")
	if err != nil || moved {
		return sha, false, err
	}
	b.say("::warning::%s could not be moved; deleting it and creating it again", branch)
	if err := b.deleteBranch(branch); err != nil {
		return sha, false, err
	}
	if err := b.createBranch(branch, sha); err != nil {
		return sha, false, err
	}
	return sha, true, nil
}
