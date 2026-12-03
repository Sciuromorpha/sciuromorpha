(function () {
    const STORAGE_KEY = "sciuromorpha-theme";

    function resolveTheme() {
        try {
            const saved = localStorage.getItem(STORAGE_KEY);
            if (saved === "light" || saved === "dark") {
                return saved;
            }
        } catch (_) {}
        return window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches
            ? "dark"
            : "light";
    }

    function applyTheme(theme) {
        document.documentElement.dataset.theme = theme;
        const btn = document.getElementById("theme-toggle-btn");
        if (btn) {
            btn.setAttribute("aria-pressed", theme === "dark" ? "true" : "false");
        }
    }

    applyTheme(resolveTheme());

    document.addEventListener("DOMContentLoaded", function () {
        applyTheme(document.documentElement.dataset.theme || resolveTheme());

        const themeBtn = document.getElementById("theme-toggle-btn");
        if (themeBtn) {
            themeBtn.addEventListener("click", function () {
                const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
                try {
                    localStorage.setItem(STORAGE_KEY, next);
                } catch (_) {}
                applyTheme(next);
            });
        }

        const langSelect = document.getElementById("lang-switcher");
        if (langSelect) {
            langSelect.addEventListener("change", function () {
                const url = new URL(window.location.href);
                url.searchParams.set("lang", langSelect.value);
                window.location.assign(url.toString());
            });
        }
    });
})();
