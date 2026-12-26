# Working on the paper offline

Once TeX Live and VS Code are installed, you can edit, build and preview the paper with no internet connection. For another computer, see [Setting up a new machine](#setting-up-a-new-machine).

## Before you board

1. Close every VS Code window, then open it again. This finishes any pending update, which can otherwise stop VS Code from opening.
2. Turn on airplane mode, follow the steps below, and check that the PDF updates when you save.

## Edit with a live preview

1. In VS Code, choose **File > Open Folder** and open this folder. If VS Code asks whether you trust the authors, say yes. The LaTeX extension stays off until you do.
2. Open `main.tex` or any file in `sections/`, then press `Ctrl+Alt+V` to see the PDF beside it.
3. Edit and save. The PDF rebuilds in a few seconds and refreshes by itself.

To jump from the text to the same place in the PDF, press `Ctrl+Alt+J`. To jump back, `Ctrl`+click in the PDF.

Your build is `build/main.pdf`. Git ignores it, so everyone builds their own copy.

## Build from a terminal

Run this in this folder, then open `build\main.pdf`:

```powershell
latexmk -pdf -interaction=nonstopmode -outdir=build main.tex
```

## If the build fails

- **There's an error in your LaTeX:** press `Ctrl+Shift+M` in VS Code to see the file and line. From a terminal, look for the first line starting with `!` in `build\main.log`.
- **The error makes no sense or won't go away:** delete the `build` folder and build again. It only holds generated files.
- **`latexmk` isn't recognized:** restart VS Code or the terminal so that it finds TeX Live.
- **`File 'something.sty' not found`:** that package isn't installed, and you can't download it offline. Remove its `\usepackage` line until you land.

About 40 warnings about `\vspace` are normal. They come from the `\medskip` commands in the sections.

## Change a figure

You can edit the Spark architecture diagram offline. After changing `figures/openivm-spark-architecture.tex`, rebuild it, copy it into place, then build the paper again:

```powershell
latexmk -pdf -interaction=nonstopmode -outdir=build figures/openivm-spark-architecture.tex
Copy-Item build\openivm-spark-architecture.pdf figures\
```

The plots come from R scripts in the `openivm` repository, so you can't regenerate them from this folder.

## When you land

Overleaf doesn't see your offline edits, so you need to copy them back:

1. Sort each folder by **Date modified** to find the files you changed.
2. In Overleaf, open **History** and check whether a co-author has edited those files since you downloaded the ZIP. If so, paste in only the parts you changed, because uploading the whole file would overwrite their edits.
3. Upload the other files you changed. Leave out `build/` and `.vscode/`. Replacing a file can lose its comments and tracked changes in Overleaf.

## Setting up a new machine

1. Install [TeX Live 2026](https://tug.org/texlive/) with the full scheme, which is the default. Allow about 5 GB and at least 30 minutes. Smaller installs can be missing packages this paper needs, and MiKTeX downloads packages as you build, which doesn't work offline.
2. Install [VS Code](https://code.visualstudio.com/), then run `code --install-extension James-Yu.latex-workshop`.
3. Follow [Before you board](#before-you-board).
