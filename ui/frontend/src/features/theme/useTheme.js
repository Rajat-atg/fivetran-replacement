import { useDispatch, useSelector } from "react-redux";
import { toggleTheme, setTheme, selectThemeMode, selectIsDark } from "./themeSlice";

/**
 * Drop-in replacement for the old ThemeContext `useTheme()`.
 *
 * Returns:
 *   - theme      — 'dark' | 'light'
 *   - isDark     — boolean shorthand
 *   - toggleTheme — () => void
 *   - setTheme   — (mode: 'dark' | 'light') => void
 */
const useTheme = () => {
  const dispatch = useDispatch();
  const theme = useSelector(selectThemeMode);
  const isDark = useSelector(selectIsDark);

  return {
    theme,
    isDark,
    toggleTheme: () => dispatch(toggleTheme()),
    setTheme: (mode) => dispatch(setTheme(mode)),
  };
};

export default useTheme;
