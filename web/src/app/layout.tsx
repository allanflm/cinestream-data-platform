import type { Metadata } from "next";

export const metadata: Metadata = {
  title: "CineStream",
  description: "Indicadores de uma plataforma de streaming fictícia.",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="pt-BR">
      <body>{children}</body>
    </html>
  );
}
