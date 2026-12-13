/*
 * Loop function do ARGoS: recebe missões do ROS2 e comanda o enxame.
 *
 *  /missao_transporte  (std_msgs/String, "id|carga|x|y")  -> entrada
 *  /missao_concluida   (std_msgs/String, "id")            -> saída
 *
 * Fases: OCIOSO -> APROXIMANDO -> TRANSPORTANDO -> OCIOSO
 *  - APROXIMANDO: os 3 robôs mais próximos vão até pontos de espera ao lado da
 *    carga, do lado de onde chegam (assim ninguém precisa contornar a carga).
 *  - TRANSPORTANDO: carga e robôs andam JUNTOS (mesmo deslocamento) até o destino.
 *
 * O movimento é cinemático (MoveTo a cada tick). Se algo bloquear o passo,
 * Avancar() tenta outras direções, sempre movendo o grupo inteiro de uma vez.
 */
#include <argos3/core/simulator/loop_functions.h>
#include <argos3/core/simulator/space/space.h>
#include <argos3/core/simulator/entity/embodied_entity.h>
#include <argos3/core/utility/math/vector2.h>
#include <argos3/core/utility/math/vector3.h>
#include <argos3/core/utility/math/quaternion.h>
#include <argos3/plugins/robots/foot-bot/simulator/footbot_entity.h>
#include <argos3/plugins/simulator/entities/box_entity.h>
#include <argos3/plugins/simulator/entities/cylinder_entity.h>

#include <rclcpp/rclcpp.hpp>
#include <std_msgs/msg/string.hpp>

#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

using namespace argos;

namespace {
   const double PI                = 3.14159265358979323846;
   const Real   PASSO             = 0.04;        /* m por tick (0,4 m/s a 10 ticks/s) */
   const Real   RAIO_SLOT         = 0.45;        /* distância dos robôs ao centro da carga */
   const Real   ESPACO_SLOTS      = PI / 3.0;    /* 60° entre robôs (use 2*PI/3 para cercar a carga) */
   const Real   TOLERANCIA        = 0.05;        /* "chegou" = a menos de 5 cm do alvo */
   const Real   LIMITE_ARENA      = 2.3;
   const UInt32 NUM_CARREGADORES  = 3;
   const UInt32 LIMITE_TICKS      = 600;         /* 60 s simulados por missão */
}

class CEnxameLoopFunctions : public CLoopFunctions {

public:
   void Init(TConfigurationNode& t_tree) override;
   void Reset() override;
   void Destroy() override;
   void PreStep() override;

private:
   enum class EFase { OCIOSO, APROXIMANDO, TRANSPORTANDO };

   struct SMissao {
      std::string strId;
      std::string strCarga;
      CVector2    cDestino;
   };

   void     ReceberMissao(const std::string& str_dados);
   void     PlanejarAproximacao();
   void     Aproximar();
   void     Transportar();
   void     Concluir();
   void     PublicarConclusao(const std::string& str_id);
   bool     Avancar(const std::vector<CEmbodiedEntity*>& vec_corpos,
                    const CVector2& c_alvo, int& n_lado);
   static Real Dist2D(const CVector3& c_a, const CVector2& c_b);

   /* ROS2 */
   std::shared_ptr<rclcpp::Node>                          m_pcNo;
   rclcpp::Subscription<std_msgs::msg::String>::SharedPtr m_pcSub;
   rclcpp::Publisher<std_msgs::msg::String>::SharedPtr    m_pcPub;

   /* Entidades do ARGoS */
   std::map<std::string, CEmbodiedEntity*> m_mapCorpos;
   std::vector<std::string>                m_vecRobos;

   /* Estado da missão */
   EFase                    m_eFase = EFase::OCIOSO;
   SMissao                  m_sMissao;
   std::vector<std::string> m_vecEscolhidos;   /* ids dos 3 robôs da missão */
   std::vector<CVector2>    m_vecAlvos;        /* ponto de espera de cada robô ao lado da carga */
   std::vector<int>         m_vecLados;        /* lado preferido de desvio de cada robô (+1/-1) */
   int                      m_nLadoGrupo = 1;  /* idem, para o grupo carga + robôs */
   std::set<std::string>    m_setConcluidas;
   UInt32                   m_unTicks = 0;
};

/****************************************/

void CEnxameLoopFunctions::Init(TConfigurationNode&) {
   /* Guarda os corpos de robôs e cargas pelo id */
   CSpace::TMapPerType& tRobos = GetSpace().GetEntitiesByType("foot-bot");
   for(CSpace::TMapPerType::iterator it = tRobos.begin(); it != tRobos.end(); ++it) {
      CFootBotEntity* pcRobo = any_cast<CFootBotEntity*>(it->second);
      m_mapCorpos[it->first] = &pcRobo->GetEmbodiedEntity();
      m_vecRobos.push_back(it->first);
   }
   CSpace::TMapPerType& tCilindros = GetSpace().GetEntitiesByType("cylinder");
   for(CSpace::TMapPerType::iterator it = tCilindros.begin(); it != tCilindros.end(); ++it) {
      CCylinderEntity* pcCil = any_cast<CCylinderEntity*>(it->second);
      m_mapCorpos[it->first] = &pcCil->GetEmbodiedEntity();
   }
   CSpace::TMapPerType& tCaixas = GetSpace().GetEntitiesByType("box");
   for(CSpace::TMapPerType::iterator it = tCaixas.begin(); it != tCaixas.end(); ++it) {
      CBoxEntity* pcCaixa = any_cast<CBoxEntity*>(it->second);
      m_mapCorpos[it->first] = &pcCaixa->GetEmbodiedEntity();
   }
   if(m_vecRobos.size() < NUM_CARREGADORES) {
      THROW_ARGOSEXCEPTION("São necessários pelo menos " << NUM_CARREGADORES << " foot-bots na arena");
   }

   /* ROS2 (sem tratar SIGINT, para não interferir no ARGoS) */
   if(!rclcpp::ok()) {
      rclcpp::init(0, nullptr, rclcpp::InitOptions(), rclcpp::SignalHandlerOptions::None);
   }
   m_pcNo  = std::make_shared<rclcpp::Node>("argos_enxame");
   m_pcPub = m_pcNo->create_publisher<std_msgs::msg::String>("/missao_concluida", 10);
   m_pcSub = m_pcNo->create_subscription<std_msgs::msg::String>(
      "/missao_transporte", 10,
      [this](const std_msgs::msg::String& c_msg) { ReceberMissao(c_msg.data); });

   LOG << "[ARGoS] Enxame com " << m_vecRobos.size()
       << " robôs pronto; aguardando missões em /missao_transporte" << std::endl;
}

/****************************************/

void CEnxameLoopFunctions::Reset() {
   m_eFase = EFase::OCIOSO;
   m_vecEscolhidos.clear();
   m_vecAlvos.clear();
   m_vecLados.clear();
   m_setConcluidas.clear();
   m_unTicks = 0;
}

/****************************************/

void CEnxameLoopFunctions::Destroy() {
   m_pcSub.reset();
   m_pcPub.reset();
   m_pcNo.reset();
   if(rclcpp::ok()) {
      rclcpp::shutdown();
   }
}

/****************************************/

void CEnxameLoopFunctions::PreStep() {
   rclcpp::spin_some(m_pcNo);
   if(m_eFase == EFase::OCIOSO) {
      return;
   }
   /* Garantia: uma missão nunca prende a fila por mais de LIMITE_TICKS */
   if(++m_unTicks > LIMITE_TICKS) {
      LOGERR << "[ARGoS] Tempo limite na fase "
             << (m_eFase == EFase::APROXIMANDO ? "APROXIMANDO" : "TRANSPORTANDO")
             << ": missão " << m_sMissao.strId << " abortada" << std::endl;
      Concluir();
      return;
   }
   if(m_eFase == EFase::APROXIMANDO) {
      Aproximar();
   }
   else {
      Transportar();
   }
}

/****************************************/

void CEnxameLoopFunctions::ReceberMissao(const std::string& str_dados) {
   std::vector<std::string> vecCampos;
   std::stringstream cFluxo(str_dados);
   std::string strCampo;
   while(std::getline(cFluxo, strCampo, '|')) {
      vecCampos.push_back(strCampo);
   }
   if(vecCampos.size() != 4) {
      LOGERR << "[ARGoS] Missão inválida: " << str_dados << std::endl;
      return;
   }

   const std::string strId = vecCampos[0];
   /* Duplicata de missão já concluída: a confirmação se perdeu, então reenvia */
   if(m_setConcluidas.count(strId) > 0) {
      PublicarConclusao(strId);
      return;
   }
   /* Já executando (a ponte reenvia a cada 5 s até receber a confirmação) */
   if(m_eFase != EFase::OCIOSO) {
      return;
   }

   Real fX, fY;
   try {
      fX = std::stod(vecCampos[2]);
      fY = std::stod(vecCampos[3]);
   }
   catch(const std::exception&) {
      LOGERR << "[ARGoS] Coordenadas inválidas: " << str_dados << std::endl;
      return;
   }
   const std::string strIdCarga = "carga_" + vecCampos[1];
   if(m_mapCorpos.count(strIdCarga) == 0) {
      LOGERR << "[ARGoS] Carga inexistente: " << strIdCarga << std::endl;
      return;
   }

   m_sMissao.strId    = strId;
   m_sMissao.strCarga = strIdCarga;
   m_sMissao.cDestino = CVector2(std::max(-LIMITE_ARENA, std::min(LIMITE_ARENA, fX)),
                                 std::max(-LIMITE_ARENA, std::min(LIMITE_ARENA, fY)));

   PlanejarAproximacao();

   m_unTicks = 0;
   m_eFase   = EFase::APROXIMANDO;
   LOG << "[ARGoS] Missão " << strId << ": " << strIdCarga << " -> ("
       << m_sMissao.cDestino.GetX() << ", " << m_sMissao.cDestino.GetY()
       << "), robôs " << m_vecEscolhidos[0] << ", " << m_vecEscolhidos[1]
       << ", " << m_vecEscolhidos[2] << std::endl;
}

/****************************************/

/* Escolhe os 3 robôs, os pontos de espera ao lado da carga e quem vai para qual ponto */
void CEnxameLoopFunctions::PlanejarAproximacao() {
   const CVector3 cPosCarga = m_mapCorpos.at(m_sMissao.strCarga)->GetOriginAnchor().Position;
   const CVector2 cCarga2D(cPosCarga.GetX(), cPosCarga.GetY());

   /* 1) Os 3 robôs mais próximos da carga */
   std::vector<std::pair<Real, std::string> > vecDist;
   for(UInt32 i = 0; i < m_vecRobos.size(); ++i) {
      const CVector3 cPos = m_mapCorpos.at(m_vecRobos[i])->GetOriginAnchor().Position;
      vecDist.push_back(std::make_pair(Dist2D(cPos, cCarga2D), m_vecRobos[i]));
   }
   std::sort(vecDist.begin(), vecDist.end());
   m_vecEscolhidos.clear();
   for(UInt32 k = 0; k < NUM_CARREGADORES; ++k) {
      m_vecEscolhidos.push_back(vecDist[k].second);
   }

   /* 2) Três pontos de espera lado a lado, do lado de onde o robô mais próximo chega.
         Assim os robôs não precisam contornar a carga para chegar ao seu ponto. */
   const CVector3 cPosPrimeiro = m_mapCorpos.at(m_vecEscolhidos[0])->GetOriginAnchor().Position;
   const CRadians cBase = CVector2(cPosPrimeiro.GetX() - cCarga2D.GetX(),
                                   cPosPrimeiro.GetY() - cCarga2D.GetY()).Angle();
   CVector2 acPontos[NUM_CARREGADORES];
   for(UInt32 k = 0; k < NUM_CARREGADORES; ++k) {
      const CRadians cAng = cBase + CRadians((static_cast<Real>(k) - 1.0) * ESPACO_SLOTS);
      acPontos[k] = CVector2(cCarga2D.GetX() + RAIO_SLOT * Cos(cAng),
                             cCarga2D.GetY() + RAIO_SLOT * Sin(cAng));
   }

   /* 3) Atribuição robô -> ponto com a menor soma de distâncias (testa as 6 permutações).
         Esse critério garante que os trajetos retos dos robôs nunca se cruzam. */
   UInt32 aunPerm[NUM_CARREGADORES]   = {0, 1, 2};
   UInt32 aunMelhor[NUM_CARREGADORES] = {0, 1, 2};
   Real fMenorSoma = -1.0;
   do {
      Real fSoma = 0.0;
      for(UInt32 k = 0; k < NUM_CARREGADORES; ++k) {
         const CVector3 cPos = m_mapCorpos.at(m_vecEscolhidos[k])->GetOriginAnchor().Position;
         fSoma += Dist2D(cPos, acPontos[aunPerm[k]]);
      }
      if(fMenorSoma < 0.0 || fSoma < fMenorSoma) {
         fMenorSoma = fSoma;
         std::copy(aunPerm, aunPerm + NUM_CARREGADORES, aunMelhor);
      }
   } while(std::next_permutation(aunPerm, aunPerm + NUM_CARREGADORES));

   m_vecAlvos.clear();
   for(UInt32 k = 0; k < NUM_CARREGADORES; ++k) {
      m_vecAlvos.push_back(acPontos[aunMelhor[k]]);
   }
   m_vecLados.assign(static_cast<size_t>(NUM_CARREGADORES), 1);
   m_nLadoGrupo = 1;
}

/****************************************/

void CEnxameLoopFunctions::Aproximar() {
   bool bTodosNoLugar = true;
   for(UInt32 k = 0; k < m_vecEscolhidos.size(); ++k) {
      CEmbodiedEntity* pcRobo = m_mapCorpos.at(m_vecEscolhidos[k]);
      if(Dist2D(pcRobo->GetOriginAnchor().Position, m_vecAlvos[k]) > TOLERANCIA) {
         Avancar(std::vector<CEmbodiedEntity*>(1, pcRobo), m_vecAlvos[k], m_vecLados[k]);
         bTodosNoLugar = false;
      }
   }
   if(bTodosNoLugar) {
      m_eFase = EFase::TRANSPORTANDO;
      LOG << "[ARGoS] Robôs posicionados; transportando " << m_sMissao.strCarga << std::endl;
   }
}

/****************************************/

void CEnxameLoopFunctions::Transportar() {
   CEmbodiedEntity* pcCarga = m_mapCorpos.at(m_sMissao.strCarga);
   if(Dist2D(pcCarga->GetOriginAnchor().Position, m_sMissao.cDestino) <= TOLERANCIA) {
      Concluir();
      return;
   }
   /* Grupo = carga + 3 robôs; todos recebem o mesmo deslocamento */
   std::vector<CEmbodiedEntity*> vecGrupo(1, pcCarga);
   for(UInt32 k = 0; k < m_vecEscolhidos.size(); ++k) {
      vecGrupo.push_back(m_mapCorpos.at(m_vecEscolhidos[k]));
   }
   Avancar(vecGrupo, m_sMissao.cDestino, m_nLadoGrupo);
}

/****************************************/

void CEnxameLoopFunctions::Concluir() {
   m_setConcluidas.insert(m_sMissao.strId);
   PublicarConclusao(m_sMissao.strId);
   LOG << "[ARGoS] Missão " << m_sMissao.strId << " concluída" << std::endl;
   m_eFase = EFase::OCIOSO;
   m_vecEscolhidos.clear();
}

/****************************************/

void CEnxameLoopFunctions::PublicarConclusao(const std::string& str_id) {
   std_msgs::msg::String cMsg;
   cMsg.data = str_id;
   m_pcPub->publish(cMsg);
}

/****************************************/

/*
 * Move TODOS os corpos de 'vec_corpos' um passo na direção de 'c_alvo' (a direção é
 * calculada a partir do primeiro corpo). Todos andam o mesmo deslocamento, então o
 * grupo não se deforma. O passo só é feito se NENHUM corpo colidir (MoveTo com
 * b_check_only = true apenas testa).
 *
 * Se a direção direta estiver bloqueada, tenta 12 direções em ordem: 0°, +30°, -30°,
 * +60°, -60° ... até 180°, começando pelo lado que funcionou da última vez (n_lado).
 * Isso faz o grupo deslizar ao longo do obstáculo sem ficar oscilando.
 */
bool CEnxameLoopFunctions::Avancar(const std::vector<CEmbodiedEntity*>& vec_corpos,
                                   const CVector2& c_alvo, int& n_lado) {
   const CVector3 cRef = vec_corpos[0]->GetOriginAnchor().Position;
   const CVector2 cDelta(c_alvo.GetX() - cRef.GetX(), c_alvo.GetY() - cRef.GetY());
   const Real fDist = cDelta.Length();
   if(fDist < 1e-9) {
      return true;
   }
   const Real fAndar = std::min(PASSO, fDist);
   const CRadians cRumo = cDelta.Angle();

   for(int i = 0; i < 12; ++i) {
      const int nPassos = (i + 1) / 2;
      const int nSinal  = (i % 2 == 1) ? 1 : -1;
      const int nDesvio = (i == 0) ? 0 : nSinal * n_lado * nPassos;   /* em múltiplos de 30° */
      const CRadians cAng = cRumo + CRadians(nDesvio * PI / 6.0);
      const CVector3 cPasso(fAndar * Cos(cAng), fAndar * Sin(cAng), 0.0);
      const CQuaternion cOrientacao(cAng, CVector3::Z);

      /* O passo só vale se todos os corpos do grupo puderem andar */
      bool bLivre = true;
      for(CEmbodiedEntity* pcCorpo : vec_corpos) {
         if(!pcCorpo->MoveTo(pcCorpo->GetOriginAnchor().Position + cPasso, cOrientacao, true)) {
            bLivre = false;
            break;
         }
      }
      if(!bLivre) {
         continue;
      }
      for(CEmbodiedEntity* pcCorpo : vec_corpos) {
         pcCorpo->MoveTo(pcCorpo->GetOriginAnchor().Position + cPasso, cOrientacao, false);
      }
      if(nDesvio != 0) {
         n_lado = (nDesvio > 0) ? 1 : -1;   /* continua preferindo o lado que funcionou */
      }
      return true;
   }
   return false;   /* cercado: tenta de novo no próximo tick (o limite de tempo protege a fila) */
}

/****************************************/

Real CEnxameLoopFunctions::Dist2D(const CVector3& c_a, const CVector2& c_b) {
   return CVector2(c_a.GetX() - c_b.GetX(), c_a.GetY() - c_b.GetY()).Length();
}

REGISTER_LOOP_FUNCTIONS(CEnxameLoopFunctions, "enxame_loop_functions")
